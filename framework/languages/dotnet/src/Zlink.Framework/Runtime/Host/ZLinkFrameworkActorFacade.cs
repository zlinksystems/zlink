using Zlink.Framework.Runtime.Backend.DotNet.Mappings;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkFrameworkActorFacade(
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration registration,
    IServiceProvider services,
    ZLinkSpotRuntimeManager spots,
    ZLinkActorSessionManager actorSessionManager,
    Func<ZLinkFrameworkComponentState> getState,
    Func<IZLinkBackendSpotNode?> getActorSpotNode
)
{
    private readonly ZLinkActorEntrySpotJoinCoordinator _entrySpotJoin = new(
        registration,
        spots,
        actorSessionManager,
        getState,
        getActorSpotNode,
        runtime.Flow
    );

    private readonly ZLinkActorRemoteJoiner _remoteJoiner = new(
        runtime,
        registration,
        services,
        actorSessionManager
    );

    public async ValueTask<ZLinkActorJoinResult> JoinActorAsync(
        string spotId,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
    {
        return await JoinActorAsync(spotId, actor, request, operationId: null, cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkActorJoinResult> JoinActorAsync(
        string spotId,
        IZLinkActor actor,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        var effectiveDeadline =
            absoluteDeadline
            ?? registration.TimeProvider.GetUtcNow() + registration.DefaultRequestTimeout;
        var deadline =
            registration.TimeProvider.GetElapsedTime(0)
            + (effectiveDeadline - registration.TimeProvider.GetUtcNow());
        var actorState = actorSessionManager.GetOrCreateState(actor.Context.ActorId);
        var node = getActorSpotNode();
        if (node is not null && actorState.NativeActorRef is { } actorRef)
        {
            var target = await ZLinkActorRemoteJoiner
                .ExecuteWithDeadlineAsync(
                    token => ResolveActorJoinTargetAsync(spotId, token),
                    _remoteJoiner.RemainingTimeout(deadline),
                    cancellationToken,
                    registration.TimeProvider
                )
                .ConfigureAwait(false);
            if (target.Snapshot.ResolutionKind == ZLinkLocationResolutionKind.Closing)
                throw new ZLinkFrameworkException(
                    ZLinkAcceptedWorkAdmission.Closing.ErrorKind(),
                    $"SPOT '{spotId}' incarnation is closing."
                );
            if (target.Snapshot.NodeRid != actorRef.NodeRid)
                return await _remoteJoiner
                    .JoinAsync(
                        target,
                        actor,
                        actorState,
                        actorRef,
                        request,
                        operationId,
                        cancellationToken,
                        (effectiveDeadline, deadline)
                    )
                    .ConfigureAwait(false);
        }
        var localActivation = spots.GetActivationBySpotId(getState(), spotId);
        return await JoinLocalActorAsync(
                actor,
                actorState,
                localActivation,
                request,
                cancellationToken,
                deadline,
                absoluteDeadline
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkResolvedSpotHandle> ResolveActorJoinTargetAsync(
        string spotId,
        CancellationToken cancellationToken
    )
    {
        var resolver =
            services.GetService(typeof(ZLinkLocationAddressResolvers))
            as ZLinkLocationAddressResolvers;
        if (resolver is null)
            throw new InvalidOperationException($"SPOT '{spotId}' is not active.");

        var handle = await resolver
            .ResolveSpotHandleAsync(spotId, cancellationToken)
            .ConfigureAwait(false);
        if (handle is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"SPOT '{spotId}' has no live location row."
            );
        var snapshot = handle.Snapshot;
        if (
            services.GetService(typeof(IZLinkMeshNodeLocationResolver))
            is IZLinkMeshNodeLocationResolver peerResolver
        )
        {
            var peers = await peerResolver
                .ListLiveMeshNodesAsync(snapshot.RouterChannelId, cancellationToken)
                .ConfigureAwait(false);
            if (
                peers.Any(descriptor =>
                    descriptor.Rid.Equals(snapshot.NodeRid)
                    && descriptor.State == ZLinkFrameworkRuntimeState.Draining
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"SPOT '{spotId}' is hosted by a draining node.",
                    ZLinkRetryAdvice.DoNotRetry
                );
        }
        return handle;
    }

    private async ValueTask<ZLinkActorJoinResult> JoinLocalActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        ZLinkSpotActivation localActivation,
        ZLinkMessage request,
        CancellationToken cancellationToken,
        TimeSpan deadline,
        DateTimeOffset? absoluteDeadline
    )
    {
        var sourceActivation = actorState.Activation;
        if (ReferenceEquals(sourceActivation, localActivation))
            return new ZLinkActorJoinResult.Accepted(ToActorRef(actorState), ZLinkMessage.Empty);

        if (absoluteDeadline is null)
            return await JoinLocalActorCoreAsync(cancellationToken).ConfigureAwait(false);
        return await ZLinkActorRemoteJoiner
            .ExecuteWithDeadlineAsync(
                JoinLocalActorCoreAsync,
                _remoteJoiner.RemainingTimeout(deadline),
                cancellationToken,
                registration.TimeProvider
            )
            .ConfigureAwait(false);

        async ValueTask<ZLinkActorJoinResult> JoinLocalActorCoreAsync(
            CancellationToken cancellationToken
        )
        {
            var joinResult = await localActivation
                .JoinActorAsync(actor, request, cancellationToken)
                .ConfigureAwait(false);
            var reply = joinResult.Reply ?? ZLinkMessage.Empty;
            return joinResult.Accepted
                ? new ZLinkActorJoinResult.Accepted(ToActorRef(actorState), reply)
                : RejectedWithTrace(reply, "facade");
        }
    }

    public async ValueTask<ZLinkActorJoinResult> JoinActorEntrySpotAsync(
        IZLinkActor actor,
        ZLinkMessage request,
        ZLinkActorJoinOperationId? operationId,
        CancellationToken cancellationToken,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        var actorState = actorSessionManager.GetOrCreateState(actor.Context.ActorId);
        if (actorState.LiveActivation is null)
            return new ZLinkActorJoinResult.Accepted(ToActorRef(actorState), ZLinkMessage.Empty);

        var actorType = actorState.ActorType ?? actor.GetType().Name;
        var meshName =
            actorState.Context?.MeshName
            ?? ZLinkActorDrainCoordinator.ResolveMeshName(registration, actorType)
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actor.Context.ActorId}' does not have an owner Mesh."
            );
        _ =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Actor Entry Spot Join requires a Location Store."
            );
        var resolver =
            services.GetService(typeof(ZLinkStoreLocationResolvers)) as ZLinkStoreLocationResolvers
            ?? throw new ZLinkConfigurationException(
                "Actor Entry Spot Join requires the live MeshNode resolver."
            );
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actor.Context.ActorId}' does not have a current node identity."
            );
        var source = runtime.GetSpotNodeRuntime(actor.Context.MeshName, actorRef.NodeRid).Node;
        var effectiveDeadline =
            absoluteDeadline
            ?? registration.TimeProvider.GetUtcNow() + registration.DefaultRequestTimeout;
        var deadline =
            registration.TimeProvider.GetElapsedTime(0)
            + (effectiveDeadline - registration.TimeProvider.GetUtcNow());
        var target =
            await ZLinkActorRemoteJoiner
                .ExecuteWithDeadlineAsync(
                    token =>
                        resolver.SelectPlacementAsync(
                            meshName,
                            ZLinkPlacementObjectKind.Actor,
                            actorType,
                            source,
                            new ZLinkPlacementExclusions(),
                            token
                        ),
                    _remoteJoiner.RemainingTimeout(deadline),
                    cancellationToken,
                    registration.TimeProvider
                )
                .ConfigureAwait(false)
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"No Ready Entry Spot target is available for '{actorType}'.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );

        if (target.Rid == actorRef.NodeRid)
        {
            if (absoluteDeadline is null)
                return await _entrySpotJoin
                    .JoinAsync(target.MeshName, target.Rid, actor, request, cancellationToken)
                    .ConfigureAwait(false);
            return await ZLinkActorRemoteJoiner
                .ExecuteWithDeadlineAsync(
                    token =>
                        _entrySpotJoin.JoinAsync(
                            target.MeshName,
                            target.Rid,
                            actor,
                            request,
                            token
                        ),
                    _remoteJoiner.RemainingTimeout(deadline),
                    cancellationToken,
                    registration.TimeProvider
                )
                .ConfigureAwait(false);
        }

        return await _remoteJoiner
            .JoinEntrySpotAsync(
                target,
                actor,
                actorRef,
                request,
                operationId,
                cancellationToken,
                effectiveDeadline
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkActorJoinResult> JoinActorEntrySpotAsync(
        RoutingId spotNodeRid,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken = default,
        TaskCompletionSource? leaveCommitted = null
    )
    {
        var actorState = actorSessionManager.GetOrCreateState(actor.Context.ActorId);
        var meshName =
            actorState.Context?.MeshName
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actor.Context.ActorId}' does not have an owner Mesh."
            );
        return await _entrySpotJoin
            .JoinAsync(meshName, spotNodeRid, actor, request, cancellationToken, leaveCommitted)
            .ConfigureAwait(false);
    }

    private static ActorRef ToActorRef(ZLinkActorRuntimeState actorState)
    {
        var actorRef =
            actorState.NativeActorRef
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' does not have a native Actor ref."
            );
        var meshName =
            actorState.Activation?.MeshName
            ?? actorState.Context?.MeshName
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' does not have an owner Mesh."
            );
        return actorRef.ToNative(meshName);
    }

    private static ZLinkActorJoinResult.Rejected RejectedWithTrace(ZLinkMessage reply, string site)
    {
        Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_join_rejected site={site}"
        );
        return new ZLinkActorJoinResult.Rejected(reply);
    }
}
