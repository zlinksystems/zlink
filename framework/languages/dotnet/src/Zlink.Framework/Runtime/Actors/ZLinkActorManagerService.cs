using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorManagerService(ZLinkFrameworkRuntime runtime) : IZLinkActorManager
{
    private readonly ZLinkOwnerLeaseTracker? _leaseTracker =
        runtime.Services.GetService<ZLinkOwnerLeaseTracker>();

    public IZLinkActorCreateCall Create(string actorId, string actorType) =>
        new ZLinkActorCreateCall(
            runtime.Registration.DefaultRequestTimeout,
            (meshName, request, timeout, cancellationToken) =>
                SubmitAsync(actorId, actorType, true, meshName, request, timeout, cancellationToken)
        );

    public IZLinkActorGetOrCreateCall GetOrCreate(string actorId, string actorType) =>
        new ZLinkActorGetOrCreateCall(
            runtime.Registration.DefaultRequestTimeout,
            (meshName, request, timeout, cancellationToken) =>
                SubmitAsync(
                    actorId,
                    actorType,
                    false,
                    meshName,
                    request,
                    timeout,
                    cancellationToken
                )
        );

    public ValueTask<ActorRef?> FindAsync(
        string actorId,
        CancellationToken cancellationToken = default
    ) => ZLinkCompletionDispatcher.DeliverLifecycle(FindCoreAsync(actorId, cancellationToken));

    private async ValueTask<ActorRef?> FindCoreAsync(
        string actorId,
        CancellationToken cancellationToken
    )
    {
        using var operation = runtime.EnterOperationalRead();
        cancellationToken.ThrowIfCancellationRequested();
        var store = runtime.Registration.Locations.ResolveStore();
        if (store is null)
            return
                runtime.TryGetCreatedActorState(actorId, out var local)
                && local.NativeActorRef is { } actorRef
                ? actorRef.ToNative(
                    local.Activation?.MeshName
                        ?? local.Context?.MeshName
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"Actor '{actorId}' does not have an owner Mesh."
                        )
                )
                : null;
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var read = await store
            .ReadTypedAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var authority
            )
            || authority.State != ZLinkActorAuthorityState.Ready
            || !await HasLiveOwnerAsync(found.Snapshot, cancellationToken).ConfigureAwait(false)
        )
            return null;
        return new ActorRef(
            actorId,
            found.Snapshot.ObjectGeneration,
            authority.MeshName,
            authority.NodeRid
        );
    }

    public ValueTask<SpotRef?> FindSpotAsync(
        string actorId,
        CancellationToken cancellationToken = default
    ) => ZLinkCompletionDispatcher.DeliverLifecycle(FindSpotCoreAsync(actorId, cancellationToken));

    private async ValueTask<SpotRef?> FindSpotCoreAsync(
        string actorId,
        CancellationToken cancellationToken
    )
    {
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        cancellationToken.ThrowIfCancellationRequested();
        var store = runtime.Registration.Locations.ResolveStore();
        if (store is null)
        {
            if (
                !runtime.TryGetCreatedActorState(actorId, out var state)
                || state.SpotId is not { } spotId
            )
                return null;
            return await runtime.FindAsync(spotId, cancellationToken).ConfigureAwait(false);
        }
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var read = await store
            .ReadTypedAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var authority
            )
            || authority.State != ZLinkActorAuthorityState.Ready
            || !await HasLiveOwnerAsync(found.Snapshot, cancellationToken).ConfigureAwait(false)
        )
            return null;
        return new SpotRef(
            authority.CurrentSpotId,
            authority.CurrentSpotGeneration,
            authority.MeshName,
            authority.NodeRid
        );
    }

    public ValueTask<bool> DestroyAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default
    ) => ZLinkCompletionDispatcher.DeliverLifecycle(DestroyCoreAsync(actor, cancellationToken));

    private async ValueTask<bool> DestroyCoreAsync(
        ActorRef actor,
        CancellationToken cancellationToken
    )
    {
        using var operation = (
            await runtime.AdmitOperationAsync(allowDuringRelocation: true).ConfigureAwait(false)
        ).Enter();
        cancellationToken.ThrowIfCancellationRequested();
        var store = runtime.Registration.Locations.ResolveStore();
        if (store is null)
        {
            if (
                !runtime.TryGetActorState(actor.ActorId, out var state)
                || state.IsDispatchBlocked && !state.IsTeardownPending
                || state.NativeActorRef is not { } current
                || state.Actor is not { } instance
            )
                return false;
            if (current.Generation != actor.ObjectGeneration)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actor.ActorId}' generation is stale."
                );
            await runtime
                .DestroyActorAsync(
                    state.LiveActivation?.NodeRid ?? current.NodeRid,
                    instance,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return true;
        }

        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
        var read = await store
            .ReadTypedAuthorityAsync(authorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (read is ZLinkAuthorityReadResult.Missing)
            return false;
        var snapshot = ((ZLinkAuthorityReadResult.Found)read).Snapshot;
        if (snapshot.ObjectGeneration != actor.ObjectGeneration)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actor.ActorId}' generation is stale."
            );
        var closing = ZLinkActorAuthorityPayloadCodec.IsClosing(snapshot);
        if (
            snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || snapshot.Relocation is not null
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || !closing && !ZLinkActorAuthorityPayloadCodec.IsSteadyReady(snapshot.Payload.Span)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' is moving.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );

        var source = runtime.FindActorCreationSource(authority.MeshName, out _);
        var ownedHere =
            source is not null
            && authority.NodeRid == source.Node.RoutingId
            && authority.NodeGeneration == source.Node.MeshStatus().LifecycleGeneration;
        if (closing)
        {
            var release = !ownedHere;
            try
            {
                if (ownedHere)
                    release = !await HasLiveOwnerAsync(snapshot, cancellationToken)
                        .ConfigureAwait(false);
                // Location runtime §6.1: the release reads the owner lease from the Store itself
                // and leaves the record of a live owner unchanged.
                if (release)
                    await store
                        .ReleaseEndedReservationAsync(
                            authorityKey,
                            snapshot.StoreVersion,
                            cancellationToken: cancellationToken
                        )
                        .ConfigureAwait(false);
            }
            catch (Exception failure) when (!cancellationToken.IsCancellationRequested)
            {
                // A Closing record is an accepted destroy, whatever happens to its release.
                runtime.ErrorSink.ReportRuntimeTaskException("actor-closing-release", failure);
            }
            if (release)
                return true;
        }
        else if (
            !ownedHere
            && !await HasLiveOwnerAsync(snapshot, cancellationToken).ConfigureAwait(false)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' owner lease is not live.",
                ZLinkRetryAdvice.RetryAfterStateChange
            );

        // MeshName and NodeRid in ActorRef are route snapshots. Exact destroy
        // fences the logical incarnation by ActorId + ObjectGeneration and
        // always targets the current authority owner.
        var currentRef = new ActorRef(
            actor.ActorId,
            snapshot.ObjectGeneration,
            authority.MeshName,
            authority.NodeRid
        );
        source ??= runtime.ResolveActorCreationSource(authority.MeshName);
        if (authority.NodeRid == source.Node.RoutingId)
        {
            return await source
                .DestroyActorLocalAsync(
                    new ActorDestroyOperation(
                        1,
                        currentRef,
                        authority.NodeRid,
                        authority.NodeGeneration,
                        snapshot.AuthorityOwnerGeneration,
                        checked((ulong)snapshot.OwnerLeaseGeneration)
                    ),
                    snapshot,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(runtime.Registration.DefaultRequestTimeout);
        try
        {
            await source
                .Node.SendActorDestroyAsync(
                    currentRef.ToBackend(),
                    authority.NodeGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    checked((ulong)snapshot.OwnerLeaseGeneration),
                    deadline.Token
                )
                .ConfigureAwait(false);

            var waitAttempt = 0;
            while (true)
            {
                var observed = await store
                    .ReadAuthorityAsync(authorityKey, deadline.Token)
                    .ConfigureAwait(false);
                if (
                    observed is not ZLinkAuthorityReadResult.Found current
                    || current.Snapshot.ObjectGeneration > actor.ObjectGeneration
                    || current.Snapshot.ObjectGeneration == actor.ObjectGeneration
                        && ZLinkActorAuthorityPayloadCodec.IsClosing(current.Snapshot)
                )
                    return true;

                await DelayAuthorityObservationAsync(waitAttempt++, deadline.Token)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException failure)
            when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                $"Remote Actor destroy exceeded its deadline for '{actor.ActorId}'.",
                ZLinkRetryAdvice.RetryAfterBackoff,
                failure
            );
        }
    }

    private async ValueTask<ZLinkActorCreateResult> SubmitAsync(
        string actorId,
        string actorType,
        bool createOnly,
        string? meshName,
        ZLinkMessage createRequest,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        await runtime
            .EnsureActorNotDestroyedInCurrentTurnAsync(actorId, createOnly)
            .ConfigureAwait(false);
        var deadlineAt = DateTimeOffset.UtcNow.Add(timeout);
        var started = Stopwatch.GetTimestamp();
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);
        var submission = SubmitCoreAsync(
                actorId,
                actorType,
                createOnly,
                meshName,
                createRequest,
                timeout,
                deadlineAt,
                started,
                deadline.Token,
                cancellationToken
            )
            .AsTask();
        _ = submission.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        try
        {
            return await submission.WaitAsync(deadline.Token).ConfigureAwait(false);
        }
        catch (Exception error)
            when (error is OperationCanceledException or TimeoutException
                && deadline.IsCancellationRequested
                && !cancellationToken.IsCancellationRequested
            )
        {
            throw CreateActorCreationDeadlineException(actorId, error);
        }
    }

    private async ValueTask<ZLinkActorCreateResult> SubmitCoreAsync(
        string actorId,
        string actorType,
        bool createOnly,
        string? meshName,
        ZLinkMessage createRequest,
        TimeSpan timeout,
        DateTimeOffset deadlineAt,
        long started,
        CancellationToken deadlineToken,
        CancellationToken cancellationToken
    )
    {
        using var lease = runtime.DrainAdmission.EnterActorAdmission();
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        var acceptedLocationLifecycle = runtime.LocationLifecycle;
        var acceptedCreationTerm =
            acceptedLocationLifecycle?.CaptureOwnerExecutionTerm()
            ?? runtime.CurrentLocationExecutionTerm;
        var source = runtime.ResolveActorCreationSource(meshName);
        var store =
            runtime.Registration.Locations.ResolveStore()
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Actor creation requires a Location Store."
            );
        var selectedMesh =
            source.Registration.SpotMeshChannelName ?? source.Registration.SpotNodeName;
        var encoded = createRequest.EncodeOutbound(
            runtime.Flow,
            new ZLinkOutboundMessage(
                ZLinkDispatchErrorSurface.SpotActor,
                ZLinkDispatchMessageKind.ActorRequest,
                MeshName: selectedMesh,
                ActorId: actorId,
                MessageType: createRequest.DeclaredType
            ),
            runtime.Registration.Codecs
        );
        var applicationPayload = ZLinkApplicationPayloadEnvelopeCodec.Encode(
            ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
            encoded.ContentType,
            encoded.Payload.Bytes.Span
        );
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var resolver =
            runtime.Services.GetService<ZLinkStoreLocationResolvers>()
            ?? throw new ZLinkConfigurationException(
                "Actor creation requires the live MeshNode resolver."
            );
        var excluded = new ZLinkPlacementExclusions();
        var joinRetryAttempt = 0;
        var reselect = false;
        while (true)
        {
            if (reselect && acceptedLocationLifecycle is not null)
            {
                await acceptedLocationLifecycle
                    .WaitForExecutionTermAsync(acceptedCreationTerm, deadlineToken)
                    .ConfigureAwait(false);
                deadlineToken.ThrowIfCancellationRequested();
                reselect = false;
            }
            ZLinkMeshNodeDescriptor? target = null;
            async ValueTask<ZLinkMeshNodeDescriptor?> SelectTargetAsync() =>
                target ??= await resolver
                    .SelectPlacementAsync(
                        selectedMesh,
                        ZLinkPlacementObjectKind.Actor,
                        actorType,
                        source.Node,
                        excluded,
                        deadlineToken
                    )
                    .ConfigureAwait(false);

            if (
                await store.ReadAuthorityAsync(key, deadlineToken).ConfigureAwait(false)
                    is ZLinkAuthorityReadResult.Found current
                && await JoinExistingAsync(
                        store,
                        key,
                        actorId,
                        actorType,
                        createOnly,
                        current.Snapshot,
                        SelectTargetAsync,
                        deadlineToken
                    )
                    .ConfigureAwait(false)
                    is { } existingActor
            )
                return existingActor;

            target = await SelectTargetAsync().ConfigureAwait(false);
            if (target is null)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"No compatible Actor target is available for '{actorType}'.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            var owner = new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration);
            var creating = ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Creating,
                    actorType,
                    actorId,
                    target.EntrySpotId!,
                    target.LifecycleGeneration,
                    ZLinkSpotKind.Entry,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    selectedMesh,
                    target.Rid,
                    target.LifecycleGeneration
                )
            );
            if (acceptedLocationLifecycle is not null)
                await acceptedLocationLifecycle
                    .WaitForExecutionTermAsync(acceptedCreationTerm, deadlineToken)
                    .ConfigureAwait(false);
            deadlineToken.ThrowIfCancellationRequested();
            cancellationToken.ThrowIfCancellationRequested();
            var reservationRemaining = timeout - Stopwatch.GetElapsedTime(started);
            if (reservationRemaining <= TimeSpan.Zero)
                throw CreateActorCreationDeadlineException(actorId);
            using var reservationDeadline = new CancellationTokenSource(reservationRemaining);
            ZLinkObjectReserveResult reserve;
            try
            {
                reserve = await store
                    .ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.Actor,
                            key,
                            actorType,
                            applicationPayload,
                            new ZLinkMeshNodeDescriptorKey(selectedMesh, target.Rid),
                            target.LifecycleGeneration,
                            owner,
                            creating,
                            new ZLinkCapacityVector(1, 0, null)
                        ),
                        reservationDeadline.Token
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException error)
                when (reservationDeadline.IsCancellationRequested
                    && !cancellationToken.IsCancellationRequested
                )
            {
                throw CreateActorCreationDeadlineException(actorId, error);
            }
            if (reserve is ZLinkObjectReserveResult.PlacementCapacityExhausted)
            {
                excluded.ExcludeNode(target);
                reselect = true;
                continue;
            }
            if (reserve is ZLinkObjectReserveResult.Conflict(ZLinkAuthorityReadResult.Missing))
            {
                excluded.ExcludeRecord(target);
                reselect = true;
                continue;
            }
            if (reserve is ZLinkObjectReserveResult.TypeMismatch)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"Actor '{actorId}' is not registered as '{actorType}'."
                );
            var competing = reserve switch
            {
                ZLinkObjectReserveResult.AlreadyExists existing => existing.Current,
                ZLinkObjectReserveResult.Conflict(ZLinkAuthorityReadResult.Found found) =>
                    found.Snapshot,
                _ => null,
            };
            if (competing is not null)
            {
                var joined = await JoinExistingAsync(
                        store,
                        key,
                        actorId,
                        actorType,
                        createOnly,
                        competing,
                        SelectTargetAsync,
                        deadlineToken
                    )
                    .ConfigureAwait(false);
                if (joined is not null)
                    return joined;
                await DelayJoinRetryAsync(actorId, joinRetryAttempt++, deadlineToken)
                    .ConfigureAwait(false);
                reselect = true;
                continue;
            }
            if (reserve is not ZLinkObjectReserveResult.Reserved reserved)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' creation reservation changed.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );

            var reservation = reserved.Reservation;
            ZLinkCreationOperationId? creationOperation = null;
            if (target.Rid == source.Node.RoutingId)
            {
                try
                {
                    if (acceptedLocationLifecycle is not null)
                        await acceptedLocationLifecycle
                            .WaitForExecutionTermAsync(acceptedCreationTerm, deadlineToken)
                            .ConfigureAwait(false);
                }
                catch
                {
                    try
                    {
                        await store
                            .AbortAsync(reservation, CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                    catch
                    {
                        // Keep the accepted creation's deadline or owner-loss result.
                    }
                    throw;
                }
            }
            var targetDispatched = false;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                var fence = new ObjectReservationFence(
                    reservation.ReservationVersion,
                    reservation.StoreVersion,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    target.Rid,
                    target.LifecycleGeneration,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    1
                );
                var deadlineUnixMs = checked((ulong)deadlineAt.ToUnixTimeMilliseconds());
                var operationId = CreateOperationId();
                creationOperation = new ZLinkCreationOperationId(
                    source.Node.RoutingId,
                    source.Node.MeshStatus().LifecycleGeneration,
                    operationId.High,
                    operationId.Low
                );
                if (target.Rid == source.Node.RoutingId)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor_create_local actor={actorId} target={target.Rid} generation={target.LifecycleGeneration}"
                    );
                    var localOperation = source.CreateActorLocalAsync(
                        actorId,
                        actorType,
                        fence,
                        creationOperation.Value,
                        deadlineUnixMs,
                        acceptedCreationTerm,
                        deadlineToken
                    );
                    targetDispatched = true;
                    var local = await localOperation
                        .AsTask()
                        .WaitAsync(deadlineToken)
                        .ConfigureAwait(false);
                    return ProjectCreateResult(local.Completion, local.Reply);
                }

                var remaining = timeout - Stopwatch.GetElapsedTime(started);
                if (remaining <= TimeSpan.Zero || deadlineToken.IsCancellationRequested)
                    throw CreateActorCreationDeadlineException(actorId);
                // The mesh durable sender keeps this reservation's encoded
                // OperationId until a terminal or the original deadline.
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_create_remote actor={actorId} source={source.Node.RoutingId} target={target.Rid} generation={target.LifecycleGeneration}"
                );
                var remoteOperation = source.Node.CreateActorRemoteAsync(
                    target.Rid,
                    actorId,
                    actorType,
                    fence,
                    creationOperation.Value,
                    deadlineUnixMs,
                    remaining,
                    cancellationToken
                );
                targetDispatched = true;
                var remote = await remoteOperation.ConfigureAwait(false);
                if (remote.Completion is { } completion)
                    return DecodeRemoteResult(completion, remote.Reply);
                ZLinkMessageParts.DisposeAll(remote.Reply);
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    "Remote Actor create returned an incomplete response.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            }
            catch (Exception error)
            {
                if (
                    !deadlineToken.IsCancellationRequested
                    && creationOperation is { } operationIdentity
                )
                {
                    var retained = await ReadCreationTerminalAsync(
                            store,
                            operationIdentity,
                            actorId,
                            selectedMesh,
                            target.Rid
                        )
                        .ConfigureAwait(false);
                    if (retained is not null)
                        return retained;
                }
                await ZLinkRequestSubmissionOutcome
                    .AbortIfNotSubmittedAsync(
                        targetDispatched,
                        error,
                        async () =>
                        {
                            await store
                                .AbortAsync(reservation, CancellationToken.None)
                                .ConfigureAwait(false);
                        }
                    )
                    .ConfigureAwait(false);
                if (deadlineToken.IsCancellationRequested)
                {
                    if (cancellationToken.IsCancellationRequested)
                        throw new OperationCanceledException(cancellationToken);
                    throw CreateActorCreationDeadlineException(actorId, error);
                }
                if (!IsTargetHostRunUnavailable(error))
                    throw;
            }
            //  The target cannot host this creation in the host run generation
            //  the requester selected (Location runtime §7): exclude it and
            //  choose another candidate before the deadline.
            excluded.ExcludeNode(target);
            reselect = true;
        }
    }

    //  `routeNotConnected` (Unavailable) means the target cannot be used for
    //  this operation, for example when no registered Entry Spot type accepts
    //  the Actor type (Actor model §6.3, Framework error model §2.1).
    private static bool IsTargetHostRunUnavailable(Exception error) =>
        error
            is ZLinkFrameworkException
            {
                FrameworkFailureCode: (int)Pb.FrameworkErrorCode.RouteNotConnected,
            };

    private static MeshOperationId CreateOperationId()
    {
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes);
        return CreateOperationId(bytes);
    }

    internal static MeshOperationId CreateOperationId(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length != 16)
            throw new ArgumentException(
                "An Actor creation operation id requires exactly 16 bytes.",
                nameof(bytes)
            );
        var high = BinaryPrimitives.ReadUInt64BigEndian(bytes[..8]);
        var low = BinaryPrimitives.ReadUInt64BigEndian(bytes[8..]);
        if (high == 0 && low == 0)
            low = 1;
        return new MeshOperationId(high, low);
    }

    internal static ZLinkFrameworkException CreateActorCreationDeadlineException(
        string actorId,
        Exception? innerException = null
    ) =>
        new(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            $"Actor '{actorId}' creation deadline elapsed.",
            ZLinkRetryAdvice.RetryAfterBackoff,
            innerException
        );

    private async ValueTask<ZLinkActorCreateResult?> JoinExistingAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        string actorId,
        string actorType,
        bool createOnly,
        ZLinkAuthoritySnapshot current,
        Func<ValueTask<ZLinkMeshNodeDescriptor?>> selectTarget,
        CancellationToken cancellationToken
    )
    {
        var waitAttempt = 0;
        while (true)
        {
            var matchesType =
                current.Allocation.ObjectKind == ZLinkPlacementObjectKind.Actor
                && string.Equals(
                    current.Allocation.StableType,
                    actorType,
                    StringComparison.Ordinal
                );
            if (
                matchesType
                && !await HasLiveOwnerAsync(current, cancellationToken).ConfigureAwait(false)
            )
            {
                await ZLinkAuthorityCleanup
                    .ReleaseEndedAuthorityForCreationAsync(
                        store,
                        key,
                        current,
                        selectTarget,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var ownerRead = await store
                    .ReadAuthorityAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (ownerRead is not ZLinkAuthorityReadResult.Found reobserved)
                    return null;
                if (reobserved.Snapshot.StoreVersion != current.StoreVersion)
                {
                    current = reobserved.Snapshot;
                    continue;
                }
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' owner lease is not live.",
                    ZLinkRetryAdvice.RetryAfterStateChange
                );
            }
            if (
                !matchesType
                || !ZLinkActorAuthorityPayloadCodec.TryDecode(
                    current.Payload.Span,
                    out var authority
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"Actor '{actorId}' does not use type '{actorType}'."
                );
            if (authority.State == ZLinkActorAuthorityState.Closing && createOnly)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.AlreadyExists,
                    $"Actor '{actorId}' already exists."
                );
            if (
                current.Allocation.State == ZLinkPlacementAllocationState.Active
                && authority.State == ZLinkActorAuthorityState.Ready
            )
            {
                if (createOnly)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.AlreadyExists,
                        $"Actor '{actorId}' already exists."
                    );
                return new ZLinkActorCreateResult.Existing(
                    new ActorRef(
                        actorId,
                        current.ObjectGeneration,
                        authority.MeshName,
                        authority.NodeRid
                    )
                );
            }
            if (
                authority.State
                is not (ZLinkActorAuthorityState.Creating or ZLinkActorAuthorityState.Closing)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' creation state is invalid.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );

            await DelayJoinRetryAsync(actorId, waitAttempt++, cancellationToken)
                .ConfigureAwait(false);
            var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
            if (read is ZLinkAuthorityReadResult.Found next)
            {
                current = next.Snapshot;
                continue;
            }
            return null;
        }
    }

    private ValueTask<bool> HasLiveOwnerAsync(
        ZLinkAuthoritySnapshot snapshot,
        CancellationToken cancellationToken
    )
    {
        if (_leaseTracker is null)
            throw new ZLinkConfigurationException(
                "Actor location resolution requires the owner lease tracker."
            );
        return _leaseTracker.IsOwnerTokenLiveAsync(
            new ZLinkLocationOwnerToken(snapshot.OwnerId, snapshot.OwnerLeaseGeneration),
            cancellationToken
        );
    }

    private ZLinkActorCreateResult DecodeRemoteResult(
        ActorCreateCompletion completion,
        IReadOnlyList<Message> replyParts
    )
    {
        ZLinkMessage? reply = null;
        try
        {
            if (replyParts.Count > 1)
            {
                var header = ZLinkEnvelopeCodec.DecodeHeader(
                    replyParts,
                    runtime.Flow.CaptureEnabled
                );
                reply = ZLinkMessage.FromEnvelopePayload(
                    header.ContentType,
                    replyParts[1],
                    runtime.Registration.Codecs
                );
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }
        return ProjectCreateResult(completion, reply);
    }

    private static ZLinkActorCreateResult ProjectCreateResult(
        ActorCreateCompletion completion,
        ZLinkMessage? reply
    ) =>
        completion.Result switch
        {
            ActorCreateResult.Existing => new ZLinkActorCreateResult.Existing(completion.Actor),
            ActorCreateResult.Created => new ZLinkActorCreateResult.Created(
                completion.Actor,
                reply
            ),
            _ => new ZLinkActorCreateResult.Rejected(reply),
        };

    private ZLinkActorCreateResult DecodeCreationTerminal(
        ZLinkCreationTerminalRecord record,
        string actorId,
        string meshName,
        RoutingId targetNodeRid
    )
    {
        var terminal = ZLinkActorCreationTerminalCodec.DecodeRetained(record, actorId);
        var result = ZLinkActorCreationTerminalCodec.Result(terminal);
        if (
            result != RequestResult.Ok
            || ZLinkActorCreationTerminalCodec.ProjectCompletion(terminal.Creation)
                is not { } retained
        )
        {
            var failure = ZLinkActorCreationTerminalCodec.FailureCode(terminal);
            var kind = ZLinkBackendSpotNodeWrapper.MapLifecycleFailure((int)result, (int)failure);
            throw new ZLinkFrameworkException(
                kind,
                $"Remote Actor create failed. result={(int)result}; failure={failure}."
            );
        }
        var completion = new ActorCreateCompletion(
            retained.Result,
            retained.Result == ActorCreateResult.Rejected
                ? default
                : new ActorRef(retained.ActorId, retained.ObjectGeneration, meshName, targetNodeRid)
        );
        var reply = terminal.PayloadDescriptor is { } descriptor
            ? ZLinkMessage.FromEncoded(
                descriptor.ContentType,
                terminal.Payload.Memory,
                runtime.Registration.Codecs
            )
            : null;
        return ProjectCreateResult(completion, reply);
    }

    private async ValueTask<ZLinkActorCreateResult?> ReadCreationTerminalAsync(
        IZLinkLocationRepository store,
        ZLinkCreationOperationId operation,
        string actorId,
        string meshName,
        RoutingId targetNodeRid
    )
    {
        var replay = await store
            .ReadCreationTerminalAsync(operation, CancellationToken.None)
            .ConfigureAwait(false);
        return replay is ZLinkCreationTerminalReadResult.Found found
            ? DecodeCreationTerminal(found.Record, actorId, meshName, targetNodeRid)
            : null;
    }

    //  A join that observes an existing authority it can neither join (dead
    //  owner) nor reclaim (recovery-required fence) previously spun through
    //  reserve->join->null with no log and no backoff until the caller's
    //  deadline. Trace and back off so the cycle is visible and cheap.
    private static ValueTask DelayJoinRetryAsync(
        string actorId,
        int attempt,
        CancellationToken cancellationToken
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery($"actor_join_retry actor={actorId} attempt={attempt}");
        return DelayAuthorityObservationAsync(attempt, cancellationToken);
    }

    private static ValueTask DelayAuthorityObservationAsync(
        int attempt,
        CancellationToken cancellationToken
    ) => new(Task.Delay(TimeSpan.FromMilliseconds(1 << Math.Min(attempt, 8)), cancellationToken));
}

internal abstract class ZLinkActorCreateCallBase
{
    private readonly TimeSpan _defaultTimeout;
    private readonly string _yieldOperation;
    private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
    private readonly Func<
        string?,
        ZLinkMessage,
        TimeSpan,
        CancellationToken,
        ValueTask<ZLinkActorCreateResult>
    > _submit;
    private string? _meshName;
    private ZLinkMessage _request = ZLinkMessage.Empty;
    private TimeSpan? _timeout;
    private bool _requestSet;
    private ZLinkCallSubmissionGate _submission = new("The Actor create call");

    protected ZLinkActorCreateCallBase(
        TimeSpan defaultTimeout,
        string yieldOperation,
        Func<
            string?,
            ZLinkMessage,
            TimeSpan,
            CancellationToken,
            ValueTask<ZLinkActorCreateResult>
        > submit
    )
    {
        _defaultTimeout = defaultTimeout;
        _yieldOperation = yieldOperation;
        _submit = submit;
    }

    protected void SetMesh(string meshName)
    {
        if (_meshName is not null)
            Duplicate("InMesh");
        if (string.IsNullOrWhiteSpace(meshName))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "MeshName is required."
            );
        _meshName = meshName;
    }

    protected void SetRequest(ZLinkMessage request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (_requestSet)
            Duplicate("Request");
        _request = request;
        _requestSet = true;
    }

    protected void SetTimeout(TimeSpan timeout)
    {
        if (_timeout is not null)
            Duplicate("Timeout");
        if (timeout <= TimeSpan.Zero)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Timeout must be positive."
            );
        _timeout = timeout;
    }

    public ValueTask<ZLinkActorCreateResult> Async(CancellationToken cancellationToken = default) =>
        ZLinkCompletionDispatcher.DeliverLifecycle(SubmitAsync(cancellationToken));

    public ValueTask<ZLinkActorCreateResult> Yield(CancellationToken cancellationToken = default) =>
        ZLinkCompletionDispatcher.DeliverLifecycle(
            ZLinkApplicationExecutionContext
                .RequireYieldTurn(_turn, _yieldOperation)
                .YieldFrameworkCallAsync(SubmitAsync, cancellationToken)
        );

    private ValueTask<ZLinkActorCreateResult> SubmitAsync(CancellationToken cancellationToken)
    {
        _submission.Claim();
        return _submit(_meshName, _request, _timeout ?? _defaultTimeout, cancellationToken);
    }

    private static void Duplicate(string option) =>
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            $"{option} was already configured."
        );
}

internal sealed class ZLinkActorCreateCall(
    TimeSpan defaultTimeout,
    Func<
        string?,
        ZLinkMessage,
        TimeSpan,
        CancellationToken,
        ValueTask<ZLinkActorCreateResult>
    > submit
) : ZLinkActorCreateCallBase(defaultTimeout, "Actor creation", submit), IZLinkActorCreateCall
{
    public IZLinkActorCreateCall InMesh(string meshName)
    {
        SetMesh(meshName);
        return this;
    }

    public IZLinkActorCreateCall Request(ZLinkMessage request)
    {
        SetRequest(request);
        return this;
    }

    public IZLinkActorCreateCall Request<TRequest>(TRequest request)
    {
        SetRequest(ZLinkMessage.From(request));
        return this;
    }

    public IZLinkActorCreateCall Timeout(TimeSpan timeout)
    {
        SetTimeout(timeout);
        return this;
    }
}

internal sealed class ZLinkActorGetOrCreateCall(
    TimeSpan defaultTimeout,
    Func<
        string?,
        ZLinkMessage,
        TimeSpan,
        CancellationToken,
        ValueTask<ZLinkActorCreateResult>
    > submit
)
    : ZLinkActorCreateCallBase(defaultTimeout, "Actor get-or-create", submit),
        IZLinkActorGetOrCreateCall
{
    public IZLinkActorGetOrCreateCall InMesh(string meshName)
    {
        SetMesh(meshName);
        return this;
    }

    public IZLinkActorGetOrCreateCall Request(ZLinkMessage request)
    {
        SetRequest(request);
        return this;
    }

    public IZLinkActorGetOrCreateCall Request<TRequest>(TRequest request)
    {
        SetRequest(ZLinkMessage.From(request));
        return this;
    }

    public IZLinkActorGetOrCreateCall Timeout(TimeSpan timeout)
    {
        SetTimeout(timeout);
        return this;
    }
}
