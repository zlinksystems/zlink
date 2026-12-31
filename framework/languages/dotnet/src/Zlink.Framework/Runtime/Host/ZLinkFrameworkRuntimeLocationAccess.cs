using System.Diagnostics;
using Zlink.Framework.Runtime.Locations;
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
        return await rows.ResolveSpotRowAsync(
                new ZLinkSpotLocationKey(address.SpotId),
                (
                    Runtime: this,
                    Rows: rows,
                    Address: address,
                    Cancellation: cancellationToken,
                    Deadline: deadlineAt
                ),
                static (row, state) =>
                    state.Runtime.CompleteInstanceSpotResolution(
                        state.Rows,
                        state.Address,
                        row,
                        ZLinkLocationResolutionKind.Ready,
                        null
                    ),
                static (key, state) =>
                    state.Runtime.ResolveInstanceSpotFromStoreAsync(
                        state.Rows,
                        key,
                        state.Address,
                        state.Cancellation,
                        state.Deadline
                    )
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
                if (
                    !string.IsNullOrEmpty(address.InstanceSpotType)
                    && !string.Equals(
                        creating.StableType,
                        address.InstanceSpotType,
                        StringComparison.Ordinal
                    )
                )
                    throw InstanceSpotTypeMismatch(address.SpotId, address.InstanceSpotType);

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
        return CompleteInstanceSpotResolution(
            rows,
            address,
            resolution.Row,
            resolution.Kind,
            resolution.Authority
        );
    }

    private (
        InstanceSpotIntentAddress Address,
        ZLinkResolvedSpotHandle? Handle
    ) CompleteInstanceSpotResolution(
        ZLinkStoreLocationResolvers rows,
        InstanceSpotIntentAddress address,
        ZLinkResolvedSpotLocation? row,
        ZLinkLocationResolutionKind kind,
        ZLinkAuthoritySnapshot? snapshot
    )
    {
        if (
            kind == ZLinkLocationResolutionKind.KnownUnavailable
            && address.PendingCreationTarget is null
        )
        {
            if (
                snapshot is { } authority
                && authority.Allocation.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                    authority.Payload.Span,
                    out var existing
                )
                && existing.State == ZLinkInstanceSpotAuthorityState.Ready
            )
            {
                if (
                    !string.IsNullOrEmpty(address.InstanceSpotType)
                    && !string.Equals(
                        existing.StableType,
                        address.InstanceSpotType,
                        StringComparison.Ordinal
                    )
                )
                    throw InstanceSpotTypeMismatch(address.SpotId, address.InstanceSpotType);
                return (
                    address with
                    {
                        MeshName = existing.MeshName,
                        InstanceSpotType = existing.StableType,
                    },
                    null
                );
            }
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Instance Spot '{address.SpotId}' is currently unavailable."
            );
        }
        if (row is not null)
        {
            if (
                row.SpotKind != ZLinkSpotKind.Instance
                || (
                    !string.IsNullOrEmpty(address.InstanceSpotType)
                    && !string.Equals(
                        row.SpotType,
                        address.InstanceSpotType,
                        StringComparison.Ordinal
                    )
                )
            )
                throw InstanceSpotTypeMismatch(address.SpotId, address.InstanceSpotType);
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
        }
        return (address, null);
    }

    private static ZLinkFrameworkException InstanceSpotTypeMismatch(
        string spotId,
        string instanceSpotType
    ) =>
        new(
            ZLinkFrameworkErrorKind.TypeMismatch,
            string.IsNullOrEmpty(instanceSpotType)
                ? $"Spot '{spotId}' is not an Instance Spot."
                : $"Instance Spot '{spotId}' is not registered as '{instanceSpotType}'."
        );

    private void ThrowIfSpotResolutionShuttingDown(OperationCanceledException? cancellation = null)
    {
        if (DrainAdmission.IsShuttingDown || DrainAdmission.IsTerminallySealed)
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
        ZLinkRequestAdmission? requestAdmission = null,
        ZLinkInstancePlacement? placement = null
    )
    {
        ThrowIfSpotResolutionShuttingDown();
        _ = RequireObjectLocationStore();
        var source = ResolveActorCreationSource(
            string.IsNullOrEmpty(address.MeshName) ? null : address.MeshName
        );
        address = address with
        {
            MeshName = source.Registration.SpotMeshChannelName ?? source.Registration.SpotNodeName,
        };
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
        {
            if (placement?.LastRefusal is { } last)
                throw last;
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Mesh '{address.MeshName}' does not serve Instance Spot type '{stableType}'."
            );
        }
        address = address with { InstanceSpotType = stableType };
        var eligible = serving
            .Where(candidate =>
                placement?.Excludes(candidate) != true
                && IsEligibleInstanceCandidate(candidate, stableType)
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
            ?? throw (
                placement?.LastRefusal
                ?? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"No Ready Instance Spot target is available for '{address.InstanceSpotType}'.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                )
            );
        var deadlineUnixMs =
            placement?.DeadlineUnixMs
            ?? activationDeadlineUnixMs
            ?? checked(
                (ulong)Registration.TimeProvider.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()
            );
        if (placement is not null)
        {
            placement.DeadlineUnixMs = deadlineUnixMs;
            placement.OperationId ??= source.Node.AllocateOperationId();
        }
        var target = new InstanceSpotActivationTarget(
            address.MeshName,
            selected.Rid,
            selected.LifecycleGeneration,
            address.SpotId,
            address.InstanceSpotType,
            selected.DescriptorRevision.ToString(System.Globalization.CultureInfo.InvariantCulture)
        )
        {
            SourceOperation = placement?.OperationId,
        };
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
            if (state.FindSpotNodeByRoutingId(address.MeshName, selected.Rid) is { } localTarget)
            {
                var operationId = target.SourceOperation ?? source.Node.AllocateOperationId();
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
        catch (ZLinkFrameworkException failure)
            when (placement is not null
                && address.PendingCreationTarget is null
                && ZLinkPlacementFailure.Classify(failure) == PlacementRefusal.ExcludeRun
            )
        {
            placement.Refuse(selected, failure);
            throw;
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
        string stableType
    ) =>
        candidate.PlacementWeight > 0
        && (
            candidate.Capacity.Spots.Limit == 0
            || candidate.Capacity.Spots.Active + (long)candidate.Capacity.Spots.Reserved
                < candidate.Capacity.Spots.Limit
        )
        && candidate.ObjectCapabilities.Any(capability =>
            capability.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
            && string.Equals(capability.StableType, stableType, StringComparison.Ordinal)
        )
        && candidate.Capacity.SpotTypes.Any(capacity =>
            capacity.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
            && string.Equals(capacity.StableType, stableType, StringComparison.Ordinal)
            && (capacity.Limit == 0 || capacity.Active + (long)capacity.Reserved < capacity.Limit)
        );
}
