using System.Diagnostics;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Host;

internal sealed partial class ZLinkFrameworkRuntime
{
    /// <summary>Starts the runtime when needed and exposes the started
    /// state so the location auto-connect host can wire its per-mesh loops
    /// to the created channel and spot node runtimes.</summary>
    internal ValueTask<ZLinkFrameworkComponentState> EnsureStartedStateAsync(
        CancellationToken cancellationToken
    ) => GetStartedStateAsync(cancellationToken);

    internal async ValueTask<ZLinkResolvedSpotHandle?> ResolveSpotHandleAsync(
        string spotId,
        CancellationToken cancellationToken
    )
    {
        ZLinkSpotId.RequireCallerProvided(spotId, nameof(spotId));
        var resolver =
            Services.GetService(typeof(ZLinkLocationAddressResolvers))
            as ZLinkLocationAddressResolvers;
        return resolver is null
            ? null
            : await resolver
                .ResolveSpotHandleAsync(spotId, cancellationToken)
                .ConfigureAwait(false);
    }

    internal async ValueTask<(
        InstanceSpotIntentAddress Address,
        ZLinkResolvedSpotHandle? Handle
    )> ResolveInstanceSpotAsync(
        InstanceSpotIntentAddress address,
        CancellationToken cancellationToken,
        TimeSpan? deadlineAt
    )
    {
        ZLinkSpotId.RequireCallerProvided(address.SpotId, nameof(address.SpotId));
        var rows =
            Services.GetService(typeof(ZLinkStoreLocationResolvers)) as ZLinkStoreLocationResolvers;
        if (rows is null)
            return (address, null);
        var key = new ZLinkSpotLocationKey(address.SpotId);
        // A cached route can be older than the record, so it does not refuse a named type.
        var cached = await rows.ResolveSpotRowAsync<
            (
                ZLinkFrameworkRuntime Runtime,
                ZLinkStoreLocationResolvers Rows,
                InstanceSpotIntentAddress Address
            ),
            (InstanceSpotIntentAddress, ZLinkResolvedSpotHandle?)?
        >(
                key,
                (this, rows, address),
                static (row, state) =>
                    NamesAnotherObject(state.Address, row)
                        ? null
                        : state.Runtime.CompleteInstanceSpotResolution(
                            state.Rows,
                            state.Address,
                            row,
                            null
                        ),
                static (_, _) =>
                    ValueTask.FromResult<(InstanceSpotIntentAddress, ZLinkResolvedSpotHandle?)?>(
                        null
                    )
            )
            .ConfigureAwait(false);
        return cached
            ?? await ResolveInstanceSpotFromStoreAsync(
                    rows,
                    key,
                    address,
                    cancellationToken,
                    deadlineAt
                )
                .ConfigureAwait(false);
    }

    private async ValueTask<(
        InstanceSpotIntentAddress Address,
        ZLinkResolvedSpotHandle? Handle
    )> ResolveInstanceSpotFromStoreAsync(
        ZLinkStoreLocationResolvers rows,
        ZLinkSpotLocationKey key,
        InstanceSpotIntentAddress address,
        CancellationToken cancellationToken,
        TimeSpan? deadlineAt
    )
    {
        CancellationTokenSource? deadlineCancellation = null;
        (
            ZLinkResolvedSpotLocation? Row,
            ZLinkLocationResolutionKind Kind,
            ZLinkAuthoritySnapshot? Authority
        ) resolution;
        try
        {
            if (deadlineAt is { } requestDeadline)
                deadlineCancellation = CreateResolutionDeadlineCancellation(
                    address.SpotId,
                    requestDeadline,
                    cancellationToken
                );
            var resolutionToken = deadlineCancellation?.Token ?? cancellationToken;
            resolution = await rows.ReadSpotRowWithStatusAsync(key, resolutionToken)
                .ConfigureAwait(false);
            while (
                resolution.Authority is { } authority
                && GetCreatingInstanceSpot(authority) is { } creating
            )
            {
                RequireStoredObject(address, null, authority);

                // Normal stop seals admission before waiting for this operation to finish.
                ThrowIfSpotResolutionShuttingDown();

                var liveNodes = await rows.ListLiveMeshNodesAsync(
                        creating.MeshName,
                        resolutionToken
                    )
                    .ConfigureAwait(false);
                var pendingTarget = liveNodes.FirstOrDefault(candidate =>
                    candidate.Rid == authority.Allocation.Descriptor.Rid
                    && candidate.LifecycleGeneration
                        == authority.Allocation.DescriptorLifecycleGeneration
                );
                if (pendingTarget is not null)
                {
                    address = address with
                    {
                        MeshName = creating.MeshName,
                        InstanceSpotType = creating.StableType,
                        PendingCreationTarget = pendingTarget,
                    };
                    break;
                }

                await Task.Delay(
                        ZLinkSpotRuntimeManager.LocationConvergencePollInterval,
                        resolutionToken
                    )
                    .ConfigureAwait(false);
                resolution = await rows.ResolveSpotRowWithStatusAsync(key, resolutionToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException error)
        {
            ThrowIfSpotResolutionShuttingDown(error);
            if (
                deadlineCancellation?.IsCancellationRequested == true
                && !cancellationToken.IsCancellationRequested
            )
                throw InstanceSpotResolutionDeadlineElapsed(address.SpotId);
            throw;
        }
        finally
        {
            deadlineCancellation?.Dispose();
        }
        return CompleteInstanceSpotResolution(rows, address, resolution.Row, resolution.Authority);
    }

    private (
        InstanceSpotIntentAddress Address,
        ZLinkResolvedSpotHandle? Handle
    ) CompleteInstanceSpotResolution(
        ZLinkStoreLocationResolvers rows,
        InstanceSpotIntentAddress address,
        ZLinkResolvedSpotLocation? row,
        ZLinkAuthoritySnapshot? snapshot
    )
    {
        RequireStoredObject(address, row, snapshot);
        // The current owner takes the message; the Mesh of the caller does not limit it (§4).
        if (row is not null)
            return (
                address,
                new ZLinkResolvedSpotHandle(
                    new ZLinkSpotHandleSnapshot(
                        row.MeshName,
                        row.OwnerNodeRid,
                        row.SpotId,
                        row.SpotGeneration,
                        row.SpotKind,
                        row.AuthorityOwnerGeneration,
                        row.OwnerNodeGeneration,
                        checked((ulong)row.LeaseGeneration),
                        row.OwnerId,
                        row.StoreVersion
                    ),
                    row.AuthorityOwnerGeneration,
                    _ =>
                        ValueTask.FromResult<(ZLinkSpotHandleSnapshot Snapshot, ulong Version)?>(
                            null
                        ),
                    () => rows.InvalidateSpotRouteAsync(new ZLinkSpotLocationKey(address.SpotId))
                )
            );
        if (address.PendingCreationTarget is not null)
            return (address, null);
        if (snapshot is null)
        {
            // Only an ID without a record is placed in the Mesh that the caller named.
            var source = ResolveActorCreationSource(
                string.IsNullOrEmpty(address.MeshName) ? null : address.MeshName
            );
            return (
                address with
                {
                    MeshName =
                        source.Registration.SpotMeshChannelName ?? source.Registration.SpotNodeName,
                },
                null
            );
        }
        if (
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var existing
            )
            && existing.State == ZLinkInstanceSpotAuthorityState.Ready
        )
            return (
                address with
                {
                    MeshName = existing.MeshName,
                    InstanceSpotType = existing.StableType,
                    EndedAllocation = snapshot.Allocation,
                },
                null
            );
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Instance Spot '{address.SpotId}' is currently unavailable."
        );
    }

    private static bool NamesAnotherType(InstanceSpotIntentAddress address, string storedType) =>
        !string.IsNullOrEmpty(address.InstanceSpotType)
        && !string.Equals(storedType, address.InstanceSpotType, StringComparison.Ordinal);

    private static bool NamesAnotherObject(
        InstanceSpotIntentAddress address,
        ZLinkResolvedSpotLocation row
    ) => row.SpotKind != ZLinkSpotKind.Instance || NamesAnotherType(address, row.SpotType);

    /// <summary>
    /// A record in any state decides the kind and the type before a Mesh or a candidate is looked
    /// for (spec 03-spot-actor/06-spot-address-messaging §4.1, §4.2).
    /// </summary>
    private static void RequireStoredObject(
        InstanceSpotIntentAddress address,
        ZLinkResolvedSpotLocation? row,
        ZLinkAuthoritySnapshot? snapshot
    )
    {
        var another = row is not null
            ? NamesAnotherObject(address, row)
            : snapshot?.Allocation is { } stored
                && (
                    stored.ObjectKind != ZLinkPlacementObjectKind.InstanceSpot
                    || NamesAnotherType(address, stored.StableType)
                );
        if (another)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                string.IsNullOrEmpty(address.InstanceSpotType)
                    ? $"Spot '{address.SpotId}' is not an Instance Spot."
                    : $"Instance Spot '{address.SpotId}' is not registered as '{address.InstanceSpotType}'."
            );
    }

    private void ThrowIfSpotResolutionShuttingDown(OperationCanceledException? cancellation = null)
    {
        if (DrainAdmission.IsSealedForShutdown)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "ZLink framework runtime is shutting down.",
                innerException: cancellation
            );
    }

    private CancellationTokenSource CreateResolutionDeadlineCancellation(
        string spotId,
        TimeSpan deadlineAt,
        CancellationToken cancellationToken
    )
    {
        var remaining = deadlineAt - Registration.TimeProvider.GetElapsedTime(0);
        if (remaining <= TimeSpan.Zero)
            throw InstanceSpotResolutionDeadlineElapsed(spotId);
        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cancellation.CancelAfter(remaining);
        return cancellation;
    }

    private static ZLinkInstanceSpotAuthorityPayload? GetCreatingInstanceSpot(
        ZLinkAuthoritySnapshot authority
    ) =>
        authority.Allocation.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
        && authority.Allocation.State == ZLinkPlacementAllocationState.Reserved
        && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
            authority.Payload.Span,
            out var creating
        )
        && creating.State == ZLinkInstanceSpotAuthorityState.Creating
            ? creating
            : null;

    private static ZLinkFrameworkException InstanceSpotResolutionDeadlineElapsed(string spotId) =>
        new(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            $"Instance Spot '{spotId}' deadline elapsed while resolving authority.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

    internal async ValueTask<IReadOnlyList<Message>> ActivateInstanceSpotAsync(
        InstanceSpotIntentAddress address,
        IReadOnlyList<Message> parts,
        bool request,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken,
        ulong? activationDeadlineUnixMs = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        _ =
            Registration.Locations.ResolveStore()
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Instance Spot activation requires a Location Store."
            );
        // The ID of a record exists, so it is not NotFound (§4.1).
        var withoutTarget = address is { EndedAllocation: null, PendingCreationTarget: null }
            ? ZLinkFrameworkErrorKind.NotFound
            : ZLinkFrameworkErrorKind.Unavailable;
        var source =
            FindActorCreationSource(address.MeshName, out var candidateCount)
            ?? (
                candidateCount == 0
                    ? throw new ZLinkFrameworkException(
                        withoutTarget,
                        $"Object MeshNode '{address.MeshName}' is not registered."
                    )
                    : ResolveActorCreationSource(address.MeshName)
            );
        var resolver =
            Services.GetService(typeof(IZLinkMeshNodeLocationResolver))
                as IZLinkMeshNodeLocationResolver
            ?? Services.GetService(typeof(ZLinkStoreLocationResolvers))
                as ZLinkStoreLocationResolvers
            ?? throw new ZLinkConfigurationException(
                "Instance Spot activation requires the live MeshNode resolver."
            );
        var descriptors = await resolver
            .ListLiveMeshNodesAsync(address.MeshName, cancellationToken)
            .ConfigureAwait(false);
        var serving = descriptors.Where(static candidate =>
            candidate.State == ZLinkFrameworkRuntimeState.Serving
            && candidate.ObjectRole == ZLinkMeshNodeObjectRole.Server
        );
        var types = serving
            .SelectMany(static candidate => candidate.ObjectCapabilities)
            .Where(static capability =>
                capability.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
            )
            .Select(static capability => capability.StableType)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        var stableType = address.InstanceSpotType;
        if (string.IsNullOrEmpty(stableType))
        {
            if (types.Length > 1)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "InstanceSpot(instanceSpotType) is required when a Mesh serves multiple Instance Spot types."
                );
            stableType = types.SingleOrDefault() ?? string.Empty;
        }
        if (
            address.PendingCreationTarget is null
            && !types.Contains(stableType, StringComparer.Ordinal)
        )
            throw new ZLinkFrameworkException(
                withoutTarget,
                $"Mesh '{address.MeshName}' does not serve Instance Spot type '{stableType}'."
            );
        address = address with { InstanceSpotType = stableType };
        var eligible = serving
            .Where(candidate =>
                IsEligibleInstanceCandidate(candidate, stableType, address.EndedAllocation)
            )
            .OrderBy(static candidate => candidate.Rid, ZLinkRoutingIdOrder.Instance)
            .ToArray();
        var selected =
            address.PendingCreationTarget
            ?? ZLinkWeightedSelector.Select(
                eligible,
                static candidate => candidate.PlacementWeight,
                ref _nextInstanceActivationSelection
            )
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"No Ready Instance Spot target is available for '{address.InstanceSpotType}'.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        var deadlineUnixMs =
            activationDeadlineUnixMs
            ?? checked(
                (ulong)Registration.TimeProvider.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()
            );
        var target = new InstanceSpotActivationTarget(
            address.MeshName,
            selected.Rid,
            selected.LifecycleGeneration,
            address.SpotId,
            address.InstanceSpotType,
            selected.DescriptorRevision.ToString(System.Globalization.CultureInfo.InvariantCulture)
        );
        var sourceStatus = source.Node.MeshStatus();
        var sourceSpotId = ZLinkSpotAmbientContext.CurrentOrDefault?.SpotId ?? string.Empty;
        var state =
            _state
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Framework runtime is not started."
            );
        try
        {
            if (state.FindSpotNodeByRoutingId(selected.Rid) is { } localTarget)
            {
                var operationId = source.Node.AllocateOperationId();
                var local = await localTarget
                    .ActivateInstanceSpotLocalAsync(
                        target,
                        source.Node.RoutingId,
                        sourceStatus.LifecycleGeneration,
                        operationId,
                        sourceSpotId,
                        parts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray(),
                        request,
                        deadlineUnixMs,
                        metadata,
                        cancellationToken,
                        requestAdmission: requestAdmission
                    )
                    .ConfigureAwait(false);
                if (local.Result != RequestResult.Ok)
                    throw ZLinkRequestFailureMapper.CreateCompletionException(
                        local.Result,
                        (int)local.FailureCode,
                        "Local Instance Spot activation"
                    );
                return ZLinkRawRouterServicePort.CreateMessages(local.ReplyParts);
            }
            return await source
                .Node.ActivateInstanceSpotAsync(
                    target,
                    sourceSpotId,
                    parts,
                    request,
                    deadlineUnixMs,
                    timeout,
                    metadata,
                    cancellationToken,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            var failurePacketName = Flow.DispatchErrorsEnabled
                ? TryReadEnvelopeHeaderForTrace(parts)?.MessageName
                : null;
            ReportInstanceSpotFailure(
                address.MeshName,
                selected.Rid,
                address.SpotId,
                address.InstanceSpotType,
                request,
                failurePacketName,
                failure,
                requestAdmission
            );
            throw;
        }
    }

    internal void ReportInstanceSpotFailure(
        string meshName,
        RoutingId targetRid,
        string spotId,
        string? stableType,
        bool request,
        string? packetName,
        Exception failure,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        if (!Flow.DispatchErrorsEnabled)
            return;
        // An existing admission belongs to the caller. Without one, only a
        // typed submit failure establishes that the target never accepted it.
        if (
            request
            && (
                requestAdmission is not null
                    ? requestAdmission.IsAdmitted
                    : failure is not ZlinkSubmitException
                        && failure.InnerException is not ZlinkSubmitException
            )
        )
            return;
        if (
            request
            && failure is ZLinkFrameworkException frameworkFailure
            && ZLinkSpotHandleRequestExecution.IsInstanceAuthorityRefusal(frameworkFailure)
        )
            return;
        Flow.TraceDispatchError(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.InstanceSpot,
                request ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
                ZLinkDispatchErrorReporter.ReasonFrom(failure),
                request ? ZLinkDispatchErrorAction.FailCaller : ZLinkDispatchErrorAction.Drop,
                packetName,
                SpotId: spotId,
                MeshName: meshName,
                TargetRid: targetRid.ToString(),
                InstanceSpotType: stableType,
                Exception: failure
            )
        );
    }

    private static bool IsEligibleInstanceCandidate(
        ZLinkMeshNodeDescriptor candidate,
        string stableType,
        ZLinkPlacementAllocation? ended
    )
    {
        // The target releases the ended record before it reserves, so on its own node the space of
        // that record comes back.
        var returned =
            ended?.Descriptor == new ZLinkMeshNodeDescriptorKey(candidate.MeshName, candidate.Rid)
                ? ended.Capacity
                : null;
        return candidate.PlacementWeight > 0
            && HasSpace(
                candidate.Capacity.Spots.Active,
                candidate.Capacity.Spots.Reserved,
                candidate.Capacity.Spots.Limit,
                returned?.Spots ?? 0
            )
            && candidate.ObjectCapabilities.Any(capability =>
                capability.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                && string.Equals(capability.StableType, stableType, StringComparison.Ordinal)
            )
            && candidate.Capacity.SpotTypes.Any(capacity =>
                capacity.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                && string.Equals(capacity.StableType, stableType, StringComparison.Ordinal)
                && HasSpace(
                    capacity.Active,
                    capacity.Reserved,
                    capacity.Limit,
                    returned?.SpotType is { } type && type.StableType == stableType ? type.Count : 0
                )
            );

        static bool HasSpace(int active, int reserved, int limit, int returned) =>
            limit == 0 || active + (long)reserved - returned < limit;
    }
}
