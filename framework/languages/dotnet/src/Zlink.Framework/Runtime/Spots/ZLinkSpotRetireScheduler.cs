using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

/// <summary>
/// Target-side bridge for the service-wire relocation operation. The bridge
/// stages factory, application Restore, accepted journal and timers without
/// making the activation visible. It publishes only after the source commits
/// the aggregate authority fence.
/// </summary>
internal interface IZLinkSpotRetireTarget
{
    ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
        ZLinkSpotRetireInventory inventory,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    );

    ValueTask<ZLinkSpotRetireReservation?> TryReserveForPreflightAsync(
        ZLinkSpotRetireInventory inventory,
        ZLinkRetirePreflightPlan plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    ) => TryReserveAsync(inventory, selection, cancellationToken);

    ValueTask StageAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkPreparedSpotRetireStaging relocation,
        Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
        Action cutoverTerminal,
        DateTimeOffset deadline,
        CancellationToken cancellationToken
    );

    ValueTask<ulong> PublishAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        DateTimeOffset restoreDeadline,
        CancellationToken cancellationToken
    );

    ValueTask AbortAsync(ZLinkSpotRetireReservation reservation, ZLinkAggregateFence? fence);

    ValueTask RelayCommittedAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        IReadOnlyList<ZLinkAcceptedWorkRecord> held,
        CancellationToken cancellationToken
    );
}

internal sealed class ZLinkRetirePreflightPlan
{
    private readonly Dictionary<(ZLinkMeshName MeshName, RoutingId NodeRid), Usage> _usage = [];

    internal bool HasReservations => _usage.Count != 0;

    internal bool TryReserve(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkCapacityVector capacity,
        int activationCount = 1
    )
    {
        var key = (
            ZLinkMeshName.FromBoundary(descriptor.MeshName, nameof(descriptor)),
            descriptor.Rid
        );
        _usage.TryGetValue(key, out var used);
        used ??= new Usage();
        if (
            !ZLinkSpotRetireTargetRuntime.HasHeadroom(
                descriptor.Capacity.Actors,
                checked(used.Actors + capacity.Actors)
            )
            || !ZLinkSpotRetireTargetRuntime.HasHeadroom(
                descriptor.Capacity.Spots,
                checked(used.Spots + capacity.Spots)
            )
            || descriptor.ActivationConcurrency.Limit - descriptor.ActivationConcurrency.Active
                < checked(used.Activations + activationCount)
        )
            return false;

        if (capacity.SpotType is { } delta)
        {
            var typeCapacity = descriptor.Capacity.SpotTypes.SingleOrDefault(candidate =>
                candidate.ObjectKind == delta.ObjectKind
                && StringComparer.Ordinal.Equals(candidate.StableType, delta.StableType)
            );
            used.SpotTypes.TryGetValue((delta.ObjectKind, delta.StableType), out var usedForType);
            if (
                typeCapacity is null
                || !ZLinkSpotRetireTargetRuntime.HasHeadroom(
                    new ZLinkPopulationCapacity(
                        typeCapacity.Active,
                        typeCapacity.Reserved,
                        typeCapacity.Limit
                    ),
                    checked(usedForType + delta.Count)
                )
            )
                return false;
        }

        used.Actors = checked(used.Actors + capacity.Actors);
        used.Spots = checked(used.Spots + capacity.Spots);
        used.Activations = checked(used.Activations + activationCount);
        if (capacity.SpotType is { } committedType)
            used.SpotTypes[(committedType.ObjectKind, committedType.StableType)] = checked(
                used.SpotTypes.GetValueOrDefault(
                    (committedType.ObjectKind, committedType.StableType)
                ) + committedType.Count
            );
        _usage[key] = used;
        return true;
    }

    private sealed class Usage
    {
        internal int Actors { get; set; }
        internal int Spots { get; set; }
        internal int Activations { get; set; }
        internal Dictionary<
            (ZLinkPlacementObjectKind Kind, string StableType),
            int
        > SpotTypes { get; } = [];
    }
}

internal sealed record ZLinkSpotRetireInventory(
    string MeshName,
    RoutingId SourceNodeRid,
    ulong SourceNodeLifecycleGeneration,
    ZLinkLocationOwnerToken SourceOwner,
    string SpotId,
    string StableType,
    Type SpotType,
    bool InstanceSpot,
    bool PerActorShell,
    ulong ObjectGeneration,
    IReadOnlyList<string> ActorIds,
    IReadOnlyList<ZLinkObjectCapability> RequiredCapabilities
);

internal sealed record ZLinkSpotRetireReservation(
    ZLinkSpotRetireInventory Inventory,
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetDescriptorLifecycleGeneration,
    ZLinkCapacityVector Capacity,
    ZLinkLocationOwnerToken TargetOwner
);

internal sealed record ZLinkPreparedSpotRetireStaging(
    ZLinkRelocationEnvelope Envelope,
    IReadOnlyList<ZLinkAggregateRelocationParticipant> Participants
);

/// <summary>
/// Runs one source Spot relocation transaction. Any failure before authority
/// commit aborts target staging and resumes the exact source seal.
/// </summary>
internal sealed class ZLinkSpotRetireScheduler(
    IZLinkLocationRepository authorityStore,
    IZLinkSpotRetireTarget target,
    ZLinkFrameworkRuntime runtime,
    IZLinkBackendSpotNode sourceNode
)
{
    private const int MaxConcurrentParticipantIo = 8;

    internal static ZLinkFrameworkRelocationReason MapFailureReason(
        Exception exception,
        bool committed
    ) =>
        committed
            ? ZLinkFrameworkRelocationReason.RelocationFailed
            : ZLinkActorRelocationFailureException.MapReason(exception);

    internal async ValueTask<ZLinkFrameworkRelocationReason?> PreflightAsync(
        IReadOnlyList<(ZLinkSpotActivation Activation, bool Instance)> units,
        ZLinkRetirePreflightPlan plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    )
    {
        foreach (var unit in units)
        {
            if (
                await TryCreateInventoryAsync(
                        unit.Activation,
                        unit.Instance,
                        preflight: true,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
                is not { } inventory
            )
                continue;
            if (
                inventory.RequiredCapabilities.Any(static capability =>
                    capability.Policy == ZLinkObjectMaintenancePolicyKind.Disabled
                )
            )
                return ZLinkFrameworkRelocationReason.RelocationDisabled;
            if (
                await target
                    .TryReserveForPreflightAsync(inventory, plan, selection, cancellationToken)
                    .ConfigureAwait(false)
                is null
            )
                return ZLinkFrameworkRelocationReason.TargetUnavailable;
        }
        return null;
    }

    private static async ValueTask<ZLinkSpotRetireInventory?> TryCreateInventoryAsync(
        ZLinkSpotActivation activation,
        bool instanceSpot,
        bool preflight,
        CancellationToken cancellationToken
    )
    {
        if (activation.GetRelocationDecision().Eligibility == ZLinkRelocationEligibility.Skip)
            return null;
        try
        {
            return await activation
                .CreateRetireInventoryAsync(instanceSpot, preflight, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception)
            when (activation.GetRelocationDecision().Eligibility == ZLinkRelocationEligibility.Skip)
        {
            return null;
        }
    }

    internal async ValueTask<ZLinkRelocationUnitResult> TryRelocateAsync(
        ZLinkSpotActivation activation,
        bool instanceSpot,
        ZLinkRelocationTargetSelection selection,
        DateTimeOffset deadline,
        Func<ZLinkSpotActivation, ValueTask> detachSource,
        CancellationToken cancellationToken
    )
    {
        if (
            await activation.WaitForRelocationDecisionAsync(cancellationToken).ConfigureAwait(false)
            == ZLinkRelocationEligibility.Skip
        )
            return ZLinkRelocationUnitResult.Skipped();
        ZLinkRelocationMetricPolicy policy;
        try
        {
            policy =
                activation.ResolveSpotRelocationRegistrationForRetire().PolicyKind == 2
                    ? ZLinkRelocationMetricPolicy.Snapshot
                    : ZLinkRelocationMetricPolicy.Recreate;
        }
        catch (Exception)
            when (activation.GetRelocationDecision().Eligibility == ZLinkRelocationEligibility.Skip)
        {
            return ZLinkRelocationUnitResult.Skipped();
        }
        var metric = ZLinkRuntimeMetrics.CreateRelocation(
            activation.MeshName,
            instanceSpot
                ? ZLinkRelocationMetricObjectKind.InstanceSpot
                : ZLinkRelocationMetricObjectKind.UserSpot,
            policy
        );
        try
        {
            var result = await TryRelocateCoreAsync(
                    activation,
                    instanceSpot,
                    selection,
                    deadline,
                    detachSource,
                    metric,
                    cancellationToken
                )
                .ConfigureAwait(false);
            metric.CompleteSource(
                null,
                result.TerminalReason == ZLinkFrameworkRelocationReason.ShutdownRequested
                    && runtime.ShutdownToken.IsCancellationRequested
            );
            return result;
        }
        catch (OperationCanceledException) when (runtime.ShutdownToken.IsCancellationRequested)
        {
            metric.CompleteSource(null, sourceStopped: true);
            throw;
        }
        catch
        {
            metric.CompleteSource(null);
            throw;
        }
    }

    private async ValueTask<ZLinkRelocationUnitResult> TryRelocateCoreAsync(
        ZLinkSpotActivation activation,
        bool instanceSpot,
        ZLinkRelocationTargetSelection selection,
        DateTimeOffset deadline,
        Func<ZLinkSpotActivation, ValueTask> detachSource,
        ZLinkRuntimeMetrics.ZLinkRelocationMetricOperation metric,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentNullException.ThrowIfNull(detachSource);
        cancellationToken.ThrowIfCancellationRequested();
        // The deadline settles the attempt (location runtime §10). What follows the settlement,
        // on either side, ends only when this host stops.
        using var sourceStop = runtime.CreateSourceStopDeadline();
        var sourceStopToken = sourceStop.Token;

        if (
            await activation.WaitForRelocationDecisionAsync(cancellationToken).ConfigureAwait(false)
            == ZLinkRelocationEligibility.Skip
        )
            return ZLinkRelocationUnitResult.Skipped();
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_begin spot={activation.SpotId} instance={instanceSpot}"
        );
        var inventory = await TryCreateInventoryAsync(
                activation,
                instanceSpot,
                preflight: false,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (inventory is null)
            return ZLinkRelocationUnitResult.Skipped();
        var perActorShell = inventory.PerActorShell;
        IReadOnlyList<string> actorIds = perActorShell ? [] : inventory.ActorIds;
        var reservation = await target
            .TryReserveAsync(inventory, selection, cancellationToken)
            .ConfigureAwait(false);
        if (reservation is null)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_waiting_for_reservation spot={activation.SpotId}"
            );
            return ZLinkRelocationUnitResult.Pending();
        }
        ZLinkSpotRetireReservation activeReservation = reservation;
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_reserved spot={activation.SpotId} target={reservation.TargetDescriptor.Rid}"
        );

        var aggregateId = Guid.NewGuid();
        var fence = ZLinkAggregateInventory.RelocationFence(aggregateId);
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(activation.SpotId);
        var sealedSessionRoutes = new Dictionary<ZLinkActorId, ZLinkRemoteActorBoundSessionRoute>();
        var sessionRelocationContext = default(ZLinkSessionRelocationContext);
        ZLinkSpotRelocationSeal? admittedSeal;
        try
        {
            try
            {
                // Relocation 04 §4.1: the Session owner seals each bound member's
                // binding before the source stops application dispatch. Session
                // messages that arrive after this point wait at the Session owner
                // and never reach the source handoff backlog.
                if (actorIds.Count != 0)
                {
                    var coordinatorAuthority = await ReadOwnedAsync(
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(activation.SpotId),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    sessionRelocationContext = ZLinkSessionRelocationContext.Create(
                        aggregateId,
                        inventory.SourceOwner.OwnerId,
                        checked((ulong)inventory.SourceOwner.LeaseGeneration),
                        inventory.SourceNodeRid,
                        inventory.SourceNodeLifecycleGeneration,
                        coordinatorAuthority.StoreVersion
                    );
                    var sealedRoutes = new ZLinkRemoteActorBoundSessionRoute[actorIds.Count];
                    try
                    {
                        for (
                            var first = 0;
                            first < actorIds.Count;
                            first += MaxConcurrentParticipantIo
                        )
                        {
                            var count = Math.Min(
                                MaxConcurrentParticipantIo,
                                actorIds.Count - first
                            );
                            await Task.WhenAll(
                                    Enumerable
                                        .Range(first, count)
                                        .Select(async index =>
                                        {
                                            sealedRoutes[index] = await activation
                                                .SealActorBoundSessionRouteForRetireAsync(
                                                    actorIds[index],
                                                    sessionRelocationContext,
                                                    reservation.TargetDescriptor.Rid,
                                                    reservation.TargetDescriptorLifecycleGeneration,
                                                    cancellationToken
                                                )
                                                .ConfigureAwait(false);
                                        })
                                )
                                .ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        for (var index = 0; index < actorIds.Count; index++)
                            if (sealedRoutes[index].IsBound)
                                sealedSessionRoutes.Add(
                                    ZLinkActorId.FromBoundary(actorIds[index], nameof(actorIds)),
                                    sealedRoutes[index]
                                );
                    }
                }
                admittedSeal =
                    activation.RelocationCoordinationMode
                    == ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                        ? await activation
                            .WaitForRelocationReadyTurnAsync(cancellationToken)
                            .ConfigureAwait(false)
                        : await activation
                            .SealRelocationForRetireAsync(
                                allowActorClaims: perActorShell,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                var failures = new ZLinkFailureCollector(exception);
                failures.Capture(activation.CancelRelocationReadyWait);
                await failures.CaptureAsync(AbortSealedSessionRoutesAsync).ConfigureAwait(false);
                await failures
                    .CaptureAsync(() => target.AbortAsync(reservation, fence: null))
                    .ConfigureAwait(false);
                if (
                    cancellationToken.IsCancellationRequested
                    || exception is ZLinkAuthorityGenerationExhaustedException
                    || failures.BuildException() is AggregateException
                )
                    failures.ThrowIfAny();
                if (
                    activation.GetRelocationDecision().Eligibility
                    == ZLinkRelocationEligibility.Skip
                )
                    return ZLinkRelocationUnitResult.Skipped();
                return ZLinkRelocationUnitResult.Terminal(
                    MapFailureReason(exception, committed: false),
                    ZLinkRelocationCommitKnowledge.NotCommitted,
                    sourceTerminalized: true
                );
            }

            if (admittedSeal is null)
            {
                var failures = new ZLinkFailureCollector();
                failures.Capture(activation.CancelRelocationReadyWait);
                await failures.CaptureAsync(AbortSealedSessionRoutesAsync).ConfigureAwait(false);
                await failures
                    .CaptureAsync(() => target.AbortAsync(reservation, fence: null))
                    .ConfigureAwait(false);
                failures.ThrowIfAny();
                return ZLinkRelocationUnitResult.Skipped();
            }

            ZLinkFrameworkDebugLog.SpotDiscovery($"relocation_sealed spot={activation.SpotId}");
            var interruption = activation.StartRelocationInterruption(instanceSpot);

            ZLinkSpotRelocationSeal? seal = admittedSeal;
            ZLinkPreparedSpotRetireStaging? staging = null;
            ZLinkAuthoritySnapshot? sourceAuthority = null;
            ZLinkAggregateRelocationPublished? published = null;
            IReadOnlyList<ZLinkAcceptedWorkRecord> heldAtCutoff = [];
            IReadOnlyList<ZLinkAcceptedWorkRecord> committedHeld = [];
            var committed = false;
            var stageStarted = false;
            var relayReadyAccepted = false;
            var targetPublished = false;
            ulong targetAuthorityOwnerGeneration = 0;
            var messageFollowStarted = false;
            var sourceCommitted = false;
            var committedHeldValidated = false;
            var targetCompletionDelivered = false;
            var sourceCompleted = false;
            var actorCaptures = new Dictionary<ZLinkActorId, SourceActorCapture>();
            var actorMessageFollowBacklog = new List<Task<bool>>();
            Dictionary<ZLinkActorId, SourceActorCapture> activeActorCaptures = actorCaptures;
            List<Task<bool>> activeActorMessageFollowBacklog = actorMessageFollowBacklog;
            ZLinkSpotRetireInventory activeInventory = inventory;
            try
            {
                // The seal read the membership once and captured exactly those
                // members; any member excluded as Skip drops from this unit.
                var sealedActorIds = admittedSeal
                    .CapturedMembers.Select(static state => state.ActorId)
                    .Order(StringComparer.Ordinal)
                    .ToArray();
                if (!perActorShell)
                {
                    if (sealedActorIds.Any(id => !actorIds.Contains(id, StringComparer.Ordinal)))
                        throw new InvalidOperationException(
                            $"SPOT '{activation.SpotId}' participant inventory changed before the relocation seal."
                        );
                    if (sealedActorIds.Length != actorIds.Count)
                    {
                        var kept = sealedActorIds.ToHashSet(StringComparer.Ordinal);
                        foreach (var excluded in actorIds.Where(id => !kept.Contains(id)))
                        {
                            var excludedKey = ZLinkActorId.FromBoundary(excluded, nameof(excluded));
                            if (sealedSessionRoutes.Remove(excludedKey, out var excludedRoute))
                                await activation
                                    .AbortActorBoundSessionRouteSealForRetireAsync(
                                        excluded,
                                        excludedRoute,
                                        sessionRelocationContext,
                                        sourceStopToken
                                    )
                                    .ConfigureAwait(false);
                        }
                        actorIds = sealedActorIds;
                    }
                }
                // The seal started every member's handoff capture
                // (ZLinkSpotActivation.SealRelocationAsync).
                foreach (var actorState in admittedSeal.CapturedMembers)
                {
                    var sourceActor =
                        actorState.NativeActorRef
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"Actor '{actorState.ActorId}' has no source reference."
                        );
                    var actorKey = ZLinkActorId.FromBoundary(
                        actorState.ActorId,
                        nameof(actorState)
                    );
                    actorCaptures.Add(actorKey, new SourceActorCapture(actorState, sourceActor));
                }
                var spotRead = ReadOwnedAsync(spotKey, cancellationToken).AsTask();
                var actorsRead = ReadActorAuthoritiesAsync(actorIds, cancellationToken).AsTask();
                var sourceDescriptor = await ReadSourceDescriptorAsync(
                        activation.MeshName,
                        inventory.SourceNodeRid,
                        inventory.SourceNodeLifecycleGeneration,
                        inventory.SourceOwner,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var spot = await spotRead.ConfigureAwait(false);
                var actorAuthorities = await actorsRead.ConfigureAwait(false);
                var coordinator = new ZLinkAuthorityRelocation.CoordinatorFence(
                    inventory.SourceNodeRid.ToHex(),
                    inventory.SourceNodeLifecycleGeneration,
                    inventory.SourceOwner.OwnerId,
                    checked((ulong)inventory.SourceOwner.LeaseGeneration),
                    spot.StoreVersion
                );
                if (
                    spot.Relocation is not null
                    || spot.ObjectGeneration != inventory.ObjectGeneration
                    || spot.OwnerId != coordinator.OwnerId
                    || spot.OwnerLeaseGeneration != inventory.SourceOwner.LeaseGeneration
                    || spot.Allocation.Descriptor.Rid != inventory.SourceNodeRid
                    || spot.Allocation.DescriptorLifecycleGeneration != coordinator.NodeGeneration
                )
                    throw new ZLinkRelocationDataLostException(
                        "SPOT authority changed before source capture."
                    );
                if (
                    activation.GetRelocationDecision(spot).Eligibility
                    == ZLinkRelocationEligibility.Skip
                )
                {
                    await AbortUncommittedAsync().ConfigureAwait(false);
                    return ZLinkRelocationUnitResult.Skipped();
                }
                metric.Start();

                var sealedInventory = new ZLinkAggregateParticipant[actorIds.Count + 1];
                sealedInventory[0] = SourceParticipant(spotKey, spot);
                for (var index = 0; index < actorIds.Count; index++)
                    sealedInventory[index + 1] = SourceParticipant(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorIds[index]),
                        actorAuthorities[index]
                    );
                sourceAuthority = spot;
                var digest = await authorityStore
                    .SealAggregateInventoryAsync(fence, sealedInventory, cancellationToken)
                    .ConfigureAwait(false);
                var preparing = new ZLinkAuthorityRelocation(
                    aggregateId,
                    Pb.RelocationPhase.Preparing,
                    coordinator.Identity,
                    null,
                    coordinator,
                    digest,
                    checked((ulong)sourceDescriptor.ApplicationVersion)
                );
                var preparingAuthority = await WriteSourceProgressAsync(
                        spot,
                        preparing,
                        clear: false,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var application = await activation
                    .CaptureSealedRelocationApplicationStateAsync(
                        seal,
                        actorIds.ToHashSet(StringComparer.Ordinal),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                //  Spec 24:110-115, 25:211-214: one obligation per
                //  relocation unit, which includes the User/Instance Spot
                //  root itself — not only its member actors. A zero-actor
                //  Spot must still contribute an obligation. Scoped to this
                //  try block (which spans the rest of this unit's work, up
                //  to its terminal return) so it releases exactly once
                //  whether the unit finishes or this attempt fails into the
                //  surrounding catch blocks below.
                using var spotUnitShutdownToken = runtime.BeginPendingRelocationUnit();
                foreach (var capture in actorCaptures.Values)
                {
                    //  Spec 30 §11: the SafeToShutdown obligation starts at
                    //  seal, not at cutover — waiting until
                    //  cutover would let a shutdown query race
                    //  the seal-to-cutover window. Attaching the token in
                    //  the same locked call as the seal closes the window
                    //  where a status read could observe the seal without
                    //  the obligation counted, or an abort could race the
                    //  attach.
                    capture.State.Handoff.SealCapture(runtime.BeginPendingRelocationUnit());
                    capture.CommitBoundary = capture.State.Handoff.FreezeCaptureCommitBoundary();
                }
                var participants = BuildParticipants(
                    activation,
                    seal,
                    application,
                    actorIds,
                    spotKey,
                    spot,
                    actorAuthorities,
                    sealedSessionRoutes,
                    actorCaptures,
                    inventory.RequiredCapabilities,
                    includeSpotTimers: !perActorShell
                );
                var stagingEnvelope = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
                    new ZLinkRelocationEnvelope(
                        aggregateId,
                        1,
                        Convert.FromHexString(digest),
                        participants.Select(static participant => participant.Envelope).ToArray()
                    ),
                    activation.SpotId,
                    inventory.StableType,
                    inventory.SourceNodeRid,
                    sourceDescriptor.ApplicationVersion
                );
                // Direct transfer: the encoded envelope stays in memory and is
                // sent directly to the target without writing to a Relocation Store.
                staging = new ZLinkPreparedSpotRetireStaging(stagingEnvelope, participants);
                await WriteSourceProgressAsync(
                        preparingAuthority,
                        preparing with
                        {
                            Phase = Pb.RelocationPhase.Captured,
                        },
                        clear: false,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                await Task.WhenAll(
                        sealedSessionRoutes.Select(async pair =>
                        {
                            var route = pair.Value;
                            var session = new ZLinkActorBoundSession(
                                route.NodeRid,
                                route.SessionRid!.Value,
                                route.BindingToken!,
                                route.BindingGeneration,
                                route.ObjectGeneration,
                                route.AuthorityOwnerGeneration,
                                ZLinkMeshName.FromBoundary(route.MeshName!, nameof(route.MeshName)),
                                route.TargetNodeGeneration,
                                route.OwnerLeaseGeneration,
                                route.SessionOwnerNodeGeneration,
                                route.AcceptedHighWater,
                                route.SessionOwnerId ?? string.Empty,
                                route.SessionOwnerLeaseGeneration
                            );
                            await runtime
                                .ConfirmSessionOrderAsync(
                                    pair.Key.Value,
                                    inventory.SourceNodeRid,
                                    session,
                                    sessionRelocationContext,
                                    reservation.TargetDescriptor.Rid,
                                    reservation.TargetDescriptorLifecycleGeneration,
                                    sourceStopToken
                                )
                                .ConfigureAwait(false);
                        })
                    )
                    .ConfigureAwait(false);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"relocation_stage_begin spot={activation.SpotId} aggregate={aggregateId:N}"
                );
                if (activation.ExecutionStatus == ZLinkObjectExecutionStatus.OwnershipLost)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Spot execution ended before relocation staging."
                    );
                published = new ZLinkAggregateRelocationPublished(
                    new ZLinkAggregateFence(aggregateId, 1),
                    staging.Envelope
                );
                stageStarted = true;
                await target
                    .StageAsync(
                        reservation,
                        staging,
                        FreezeBoundaryAsync,
                        interruption.Complete,
                        deadline,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"relocation_stage_end spot={activation.SpotId} aggregate={aggregateId:N}"
                );
                return await CompleteSettledCommitAsync().ConfigureAwait(false);
            }
            catch (ZLinkCanonicalRelocationDurablyAbortedException)
            {
                return await RestorePreservedSourceAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                // A correlated failure reply before relay-ready is an explicit target
                // rejection (relocation §4.2), rather than an unobserved commit.
                if (
                    stageStarted
                    && !committed
                    && exception is not ZLinkFrameworkException { FrameworkFailureCode: > 0 }
                )
                {
                    return await ReconcileUncertainCommitAsync(exception).ConfigureAwait(false);
                }
                try
                {
                    await AbortUncommittedAsync().ConfigureAwait(false);
                    return ZLinkRelocationUnitResult.Terminal(
                        MapFailureReason(exception, committed: false),
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        sourceTerminalized: true
                    );
                }
                catch
                {
                    return TerminalWithUnrestoredSourceSeal(
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.Unknown
                    );
                }
            }
            async ValueTask<ZLinkRelocationUnitResult> ReconcileUncertainCommitAsync(
                Exception trigger
            )
            {
                var preservedReason =
                    !relayReadyAccepted
                    && MapFailureReason(trigger, committed: false)
                        == ZLinkFrameworkRelocationReason.DeadlineExceeded
                        ? ZLinkFrameworkRelocationReason.DeadlineExceeded
                        : ZLinkFrameworkRelocationReason.RelocationFailed;
                if (!relayReadyAccepted && published is not null)
                    published = published with { PreserveImmediately = true };
                try
                {
                    // StageAsync may have published the target before its ACK
                    // was observed. PublishAsync performs the exact aggregate
                    // fence and Location authority reconciliation; only its
                    // durable-abort result permits source restoration.
                    return await CompleteSettledCommitAsync().ConfigureAwait(false);
                }
                catch (ZLinkCanonicalRelocationDurablyAbortedException)
                {
                    return await RestorePreservedSourceAsync(preservedReason).ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    return FinishRelocationResult(
                        ZLinkRelocationUnitResult.Terminal(
                            MapFailureReason(exception, committed: targetPublished),
                            targetPublished
                                ? ZLinkRelocationCommitKnowledge.Committed
                                : ZLinkRelocationCommitKnowledge.Unknown,
                            sourceTerminalized: sourceCompleted
                        )
                    );
                }
            }

            async ValueTask<ZLinkRelocationUnitResult> RestorePreservedSourceAsync(
                ZLinkFrameworkRelocationReason reason =
                    ZLinkFrameworkRelocationReason.RelocationFailed
            )
            {
                committed = false;
                try
                {
                    await AbortUncommittedAsync().ConfigureAwait(false);
                    metric.CompleteSource(ZLinkSourceSettlement.SourcePreserved);
                    return ZLinkRelocationUnitResult.Terminal(
                        reason,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        sourceTerminalized: true
                    );
                }
                catch (Exception exception)
                {
                    ZLinkFrameworkDebugLog.TaskFailure("spot-relocation-source-restore", exception);
                    return TerminalWithUnrestoredSourceSeal(
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.Unknown
                    );
                }
            }

            async ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>> FreezeBoundaryAsync()
            {
                relayReadyAccepted = true;
                var result = await activation
                    .FreezeRelocationIngressAsync(seal!)
                    .ConfigureAwait(false);
                if (!result.Succeeded)
                    throw new InvalidOperationException(
                        "SPOT could not freeze its ingress hold at the commit boundary."
                    );
                heldAtCutoff = result.Held;
                return ResolveFrozenAcceptedJobs(heldAtCutoff);
            }

            // Command 44 abort for every member Session seal this unit installed.
            async ValueTask AbortSealedSessionRoutesAsync()
            {
                var failures = new ZLinkFailureCollector();
                foreach (var (actorId, route) in sealedSessionRoutes)
                    await failures
                        .CaptureAsync(() =>
                            activation.AbortActorBoundSessionRouteSealForRetireAsync(
                                actorId.Value,
                                route,
                                sessionRelocationContext,
                                sourceStopToken
                            )
                        )
                        .ConfigureAwait(false);
                failures.ThrowIfAny();
            }

            async ValueTask AbortUncommittedAsync()
            {
                await ExecutePrecommitAbortAsync(
                        AbortSourceProgressAsync,
                        () => target.AbortAsync(reservation, fence),
                        DiscardStagingAsync,
                        async () =>
                        {
                            if (
                                seal is not null
                                && activation.ExecutionStatus
                                    != ZLinkObjectExecutionStatus.OwnershipLost
                            )
                            {
                                await activation
                                    .CompleteRelocationReadyBeforeAbortAsync(seal, sourceStopToken)
                                    .ConfigureAwait(false);
                                if (
                                    !await activation
                                        .AbortRelocationAsync(seal)
                                        .ConfigureAwait(false)
                                )
                                    throw new ZLinkRelocationDataLostException(
                                        $"SPOT '{activation.SpotId}' could not restore its source admission seal."
                                    );
                            }
                            await RestoreSourceActorsAsync().ConfigureAwait(false);
                        },
                        AbortSealedSessionRoutesAsync,
                        ClearAbortedSourceProgressAsync
                    )
                    .ConfigureAwait(false);
            }

            ZLinkRelocationUnitResult TerminalWithUnrestoredSourceSeal(
                ZLinkFrameworkRelocationReason reason,
                ZLinkRelocationCommitKnowledge commitKnowledge
            ) =>
                FinishRelocationResult(
                    ZLinkRelocationUnitResult.Terminal(
                        reason,
                        commitKnowledge,
                        sourceTerminalized: false
                    )
                );

            ZLinkRelocationUnitResult FinishRelocationResult(ZLinkRelocationUnitResult result)
            {
                if (!sourceCompleted && seal is not null)
                    activation.MarkRelocationTerminalWithUnrestoredWork(seal);
                return result;
            }

            // The source takes its work back only while it owns the authority row with this
            // relocation ended.
            async ValueTask AbortSourceProgressAsync()
            {
                if (sourceAuthority is null)
                    return;
                await UntilStoreAnswersAsync(async token =>
                    {
                        var current = await ReadSourceAuthorityAsync(token).ConfigureAwait(false);
                        if (current.Relocation is null)
                            return true;
                        if (
                            !await ZLinkSpotRetireTargetRuntime
                                .TryPreserveSourceAsync(
                                    authorityStore,
                                    runtime,
                                    spotKey,
                                    current,
                                    new ZLinkLocationOwnerToken(
                                        sourceAuthority.OwnerId,
                                        sourceAuthority.OwnerLeaseGeneration
                                    ),
                                    fence,
                                    token
                                )
                                .ConfigureAwait(false)
                        )
                            return false;
                        await ZLinkSpotRetireTargetRuntime
                            .ReleaseEndedAggregateAsync(authorityStore, fence, token)
                            .ConfigureAwait(false);
                        return true;
                    })
                    .ConfigureAwait(false);
            }

            async ValueTask ClearAbortedSourceProgressAsync()
            {
                if (sourceAuthority is null)
                    return;
                await UntilStoreAnswersAsync(async token =>
                    {
                        // The restored Spot writes this row too, so a lost race reads it again.
                        var current = await ReadSourceAuthorityAsync(token).ConfigureAwait(false);
                        return current.Relocation is not { Phase: Pb.RelocationPhase.Aborted } ended
                            || ended.RelocationId != aggregateId
                            || await TryWriteSourceProgressAsync(current, ended, clear: true, token)
                                .ConfigureAwait(false)
                                is not null;
                    })
                    .ConfigureAwait(false);
                await ClearAbortedSourceInventoryAsync(authorityStore, fence, sourceStopToken)
                    .ConfigureAwait(false);
            }

            async ValueTask<ZLinkAuthoritySnapshot> ReadSourceAuthorityAsync(
                CancellationToken token
            )
            {
                var read = await authorityStore
                    .ReadAuthorityAsync(spotKey, token)
                    .ConfigureAwait(false);
                return
                    read is ZLinkAuthorityReadResult.Found { Snapshot: { } current }
                    && current.ObjectGeneration == sourceAuthority!.ObjectGeneration
                    && current.AuthorityOwnerGeneration == sourceAuthority.AuthorityOwnerGeneration
                    && current.OwnerId == sourceAuthority.OwnerId
                    && current.OwnerLeaseGeneration == sourceAuthority.OwnerLeaseGeneration
                    ? current
                    : throw new ZLinkRelocationDataLostException(
                        "SPOT authority no longer belongs to the aborting source."
                    );
            }

            // Repeats one authority step until the Store answers it. The end of the source lease or
            // of this host ends it.
            async ValueTask UntilStoreAnswersAsync(Func<CancellationToken, ValueTask<bool>> step)
            {
                while (true)
                {
                    sourceStopToken.ThrowIfCancellationRequested();
                    if (
                        runtime.LocationLifecycle?.IsOwnerLeaseValid(inventory.SourceOwner) == false
                    )
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "The source owner lease expired before the source took its SPOT back.",
                            ZLinkRetryAdvice.RetryAfterBackoff
                        );
                    try
                    {
                        if (await step(sourceStopToken).ConfigureAwait(false))
                            return;
                    }
                    catch (Exception error)
                        when (ZLinkLocationStoreFailure.IsIndeterminate(error, sourceStopToken))
                    {
                        ZLinkFrameworkDebugLog.TaskFailure("spot-relocation-source-restore", error);
                    }
                    await Task.Delay(
                            runtime.Registration.Locations.Options.PollingInterval,
                            sourceStopToken
                        )
                        .ConfigureAwait(false);
                }
            }

            async ValueTask<ZLinkAuthoritySnapshot> WriteSourceProgressAsync(
                ZLinkAuthoritySnapshot expected,
                ZLinkAuthorityRelocation progress,
                bool clear,
                CancellationToken token
            ) =>
                await TryWriteSourceProgressAsync(expected, progress, clear, token)
                    .ConfigureAwait(false)
                ?? throw new ZLinkRelocationDataLostException(
                    "SPOT source authority changed during relocation progress."
                );

            async ValueTask<ZLinkAuthoritySnapshot?> TryWriteSourceProgressAsync(
                ZLinkAuthoritySnapshot expected,
                ZLinkAuthorityRelocation progress,
                bool clear,
                CancellationToken token
            )
            {
                var result = await authorityStore
                    .CompareExchangeAuthorityAsync(
                        spotKey,
                        expected.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            expected.Payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                        {
                            Relocation = progress,
                            ClearRelocation = clear,
                        },
                        token
                    )
                    .ConfigureAwait(false);
                if (result is not ZLinkAuthorityCompareExchangeResult.Stored stored)
                    return null;
                await runtime
                    .RecordAuthorityWriteAsync(spotKey, stored.Snapshot)
                    .ConfigureAwait(false);
                return stored.Snapshot;
            }

            async ValueTask CompleteCommittedAsync(CancellationToken completionToken)
            {
                var committedPublication =
                    published
                    ?? throw new InvalidOperationException(
                        "Committed SPOT relocation lost its publication state."
                    );
                if (seal is null)
                    throw new InvalidOperationException(
                        "Committed SPOT relocation lost its publication state."
                    );
                if (!targetPublished)
                {
                    targetAuthorityOwnerGeneration = await target
                        .PublishAsync(reservation, committedPublication, deadline, sourceStopToken)
                        .ConfigureAwait(false);
                    targetPublished = true;
                    metric.CompleteSource(ZLinkSourceSettlement.TargetCommitted);
                    foreach (var capture in activeActorCaptures.Values)
                        ZLinkActorHandoffFrames.CompleteBoundRequests(
                            capture.CommitBoundary.Frames
                        );
                }
                committed = true;
                if (!sourceCompleted)
                {
                    var failures = new ZLinkFailureCollector();
                    await failures
                        .CaptureAsync(async () =>
                        {
                            var cutoverFailures = new ZLinkFailureCollector();
                            await cutoverFailures
                                .CaptureAsync(async () =>
                                {
                                    if (perActorShell)
                                        await activation
                                            .PublishPerActorShellRelocationPlanAsync(
                                                new ZLinkPerActorShellRelocationPlan(
                                                    reservation.TargetDescriptor.Rid,
                                                    reservation.TargetDescriptorLifecycleGeneration,
                                                    reservation.TargetOwner,
                                                    targetAuthorityOwnerGeneration
                                                ),
                                                CancellationToken.None
                                            )
                                            .ConfigureAwait(false);
                                    if (!messageFollowStarted)
                                    {
                                        var spotParticipant =
                                            committedPublication.Envelope.Participants.Single(
                                                static participant =>
                                                    participant.ObjectKind
                                                        is ZLinkPlacementObjectKind.UserSpot
                                                            or ZLinkPlacementObjectKind.InstanceSpot
                                            );
                                        activation.BeginMessageFollow(
                                            reservation.TargetDescriptor.Rid,
                                            reservation.TargetDescriptorLifecycleGeneration,
                                            spotParticipant.AuthorityOwnerGeneration,
                                            targetAuthorityOwnerGeneration,
                                            reservation.TargetOwner
                                        );
                                        await StartActorMessageFollowAsync(
                                                committedPublication,
                                                completionToken
                                            )
                                            .ConfigureAwait(false);
                                        messageFollowStarted = true;
                                    }
                                })
                                .ConfigureAwait(false);
                            await cutoverFailures
                                .CaptureAsync(() => detachSource(activation))
                                .ConfigureAwait(false);
                            await cutoverFailures
                                .CaptureAsync(async () =>
                                {
                                    if (!sourceCommitted)
                                    {
                                        var commitResult = await activation
                                            .CommitRelocationAsync(
                                                seal,
                                                preserveActorExecution: perActorShell
                                            )
                                            .ConfigureAwait(false);
                                        var releasedHeld = commitResult.Held;
                                        if (
                                            !commitResult.Succeeded
                                            || !SameAcceptedWork(heldAtCutoff, releasedHeld)
                                        )
                                            throw new ZLinkRelocationDataLostException(
                                                $"SPOT '{activation.SpotId}' accepted ingress changed after its durable root was prepared."
                                            );
                                        committedHeld = releasedHeld;
                                        sourceCommitted = true;
                                    }
                                    if (!committedHeldValidated)
                                    {
                                        ZLinkSpotRetireTargetRuntime.ValidateHeldRecords(
                                            committedHeld
                                                .Select(
                                                    static record => new ZLinkSpotRetireHeldRecord(
                                                        record.AcceptedSequence,
                                                        record.Payload.ToArray()
                                                    )
                                                )
                                                .ToArray()
                                        );
                                        committedHeldValidated = true;
                                    }
                                })
                                .ConfigureAwait(false);
                            cutoverFailures.ThrowIfAny();
                            if (!targetCompletionDelivered)
                            {
                                if (
                                    activeActorMessageFollowBacklog.Count != 0
                                    && (
                                        await Task.WhenAll(activeActorMessageFollowBacklog)
                                            .ConfigureAwait(false)
                                    ).Any(static delivered => !delivered)
                                )
                                    throw new ZLinkRelocationDataLostException(
                                        $"SPOT '{activation.SpotId}' could not deliver every pre-cutover Actor Message Follow frame."
                                    );
                                await target
                                    .RelayCommittedAsync(
                                        activeReservation,
                                        committedPublication,
                                        committedHeld,
                                        completionToken
                                    )
                                    .ConfigureAwait(false);
                                targetCompletionDelivered = true;
                            }
                        })
                        .ConfigureAwait(false);
                    foreach (var capture in activeActorCaptures.Values)
                        await failures
                            .CaptureAsync(() =>
                                runtime.FinalizeMigratedActorSourceAsync(
                                    capture.State,
                                    capture.SourceActor
                                )
                            )
                            .ConfigureAwait(false);
                    await failures
                        .CaptureAsync(async () =>
                        {
                            await ZLinkSpotNodeCatalog
                                .ScheduleRelocatedSourceCleanupAsync(
                                    runtime,
                                    activation,
                                    invokeRelocationClosing: !perActorShell
                                )
                                .ConfigureAwait(false);
                            sourceCompleted = true;
                        })
                        .ConfigureAwait(false);
                    // Authority is the visibility boundary: the unit result is
                    // already the confirmed target commit. A cleanup failure
                    // is reported and does not change that result.
                    var cleanupFailure = failures.BuildException();
                    if (cleanupFailure is not null)
                        runtime.ErrorSink.ReportRuntimeTaskException(
                            "spot-relocation-source-cleanup",
                            cleanupFailure
                        );
                }
            }

            // The only place a confirmed target commit becomes the unit result.
            async ValueTask<ZLinkRelocationUnitResult> CompleteSettledCommitAsync()
            {
                await CompleteCommittedAsync(sourceStopToken).ConfigureAwait(false);
                return FinishRelocationResult(ZLinkRelocationUnitResult.Completed());
            }

            async ValueTask StartActorMessageFollowAsync(
                ZLinkAggregateRelocationPublished committedPublication,
                CancellationToken completionToken
            )
            {
                var followTasks = activeActorCaptures.Values.Select(async capture =>
                {
                    var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(capture.State.ActorId);
                    var participant = committedPublication.Envelope.Participants.Single(candidate =>
                        candidate.ObjectKind == ZLinkPlacementObjectKind.Actor
                        && candidate.AuthorityKey == key
                    );
                    var targetRead = await authorityStore
                        .ReadAuthorityAsync(key, completionToken)
                        .ConfigureAwait(false);
                    if (targetRead is not ZLinkAuthorityReadResult.Found targetFound)
                        throw new ZLinkRelocationDataLostException(
                            $"Actor '{capture.State.ActorId}' target authority is unavailable after aggregate commit."
                        );
                    var targetActor = new ZLinkBackendActorRef(
                        activeReservation.TargetDescriptor.Rid,
                        capture.State.ActorId,
                        capture.SourceActor.Generation
                    );
                    var trailing = capture.State.Handoff.CutoverCaptureToMessageFollow(
                        capture.CommitBoundary.Frames.Count,
                        capture.SourceActor,
                        targetActor,
                        activation.MeshName,
                        activeInventory.SourceNodeLifecycleGeneration,
                        activeReservation.TargetDescriptorLifecycleGeneration,
                        participant.AuthorityOwnerGeneration,
                        targetFound.Snapshot.AuthorityOwnerGeneration,
                        checked((ulong)activeInventory.SourceOwner.LeaseGeneration),
                        checked((ulong)activeReservation.TargetOwner.LeaseGeneration),
                        runtime.Registration.Locations.Options.MessageFollowDuration,
                        runtime.Registration.Locations.Options.RelocationCutoverWaitTimeout
                    );
                    var backlog = runtime.RelayStandaloneActorRelocationTrailing(
                        capture.State,
                        capture.SourceActor,
                        trailing
                    );
                    return backlog;
                });
                foreach (var backlog in await Task.WhenAll(followTasks).ConfigureAwait(false))
                    activeActorMessageFollowBacklog.AddRange(backlog);
            }

            async ValueTask RestoreSourceActorsAsync()
            {
                foreach (
                    var state in admittedSeal.CapturedMembers.OrderBy(
                        static state => state.ActorId,
                        StringComparer.Ordinal
                    )
                )
                    await runtime
                        .RestoreStandaloneActorRelocationSourceAsync(state, activation.MeshName)
                        .ConfigureAwait(false);
            }

            ValueTask DiscardStagingAsync()
            {
                staging = null;
                return ValueTask.CompletedTask;
            }
        }
        finally
        {
            ZLinkFrameworkRuntime.CompleteSessionRelocation(sourceNode, aggregateId);
        }
    }

    private const int MaxSessionRouteUnsealAttempts = 3;

    internal static async ValueTask ExecutePrecommitAbortAsync(
        Func<ValueTask>? abortDurableAggregate,
        Func<ValueTask> cleanupTarget,
        Func<ValueTask> discardStaging,
        Func<ValueTask> resumeSource,
        Func<ValueTask> unsealSessionRoutes,
        Func<ValueTask>? afterSourceResume = null
    )
    {
        ArgumentNullException.ThrowIfNull(cleanupTarget);
        ArgumentNullException.ThrowIfNull(discardStaging);
        ArgumentNullException.ThrowIfNull(resumeSource);
        ArgumentNullException.ThrowIfNull(unsealSessionRoutes);
        if (abortDurableAggregate is not null)
            await abortDurableAggregate().ConfigureAwait(false);
        await cleanupTarget().ConfigureAwait(false);
        await discardStaging().ConfigureAwait(false);
        await resumeSource().ConfigureAwait(false);
        // The wire contract forbids waiting on session route-cancel replies
        // before source admission is restored, so the unseal follows source
        // restoration and is best-effort. The session-owner seal is fenced by the exact binding
        // identity but does not expire on its own; a lost abort is re-sent a
        // bounded number of times and anything left over clears with the
        // session lifecycle (disconnect or rebind).
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await unsealSessionRoutes().ConfigureAwait(false);
                break;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception exception)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"precommit_abort_route_unseal_failed attempt={attempt} error={exception.GetType().Name}: {exception.Message}"
                );
                if (attempt >= MaxSessionRouteUnsealAttempts)
                    break;
            }
        }
        if (afterSourceResume is not null)
            await afterSourceResume().ConfigureAwait(false);
    }

    internal static async ValueTask ClearAbortedSourceInventoryAsync(
        IZLinkLocationRepository authorityStore,
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await authorityStore
                .DiscardUnclaimedAggregateInventoryAsync(fence, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"precommit_abort_inventory_cleanup_failed error={exception.GetType().Name}: {exception.Message}"
            );
        }
    }

    private static ZLinkAggregateParticipant SourceParticipant(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot snapshot
    ) =>
        new(
            key,
            snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            snapshot.Payload,
            ZLinkAggregateInventory.NoMembershipMutation
        );

    private static ZLinkAggregateRelocationParticipant[] BuildParticipants(
        ZLinkSpotActivation activation,
        ZLinkSpotRelocationSeal seal,
        ZLinkSpotRelocationApplicationState application,
        IReadOnlyList<string> actorIds,
        ZLinkAuthorityKey spotKey,
        ZLinkAuthoritySnapshot spot,
        IReadOnlyList<ZLinkAuthoritySnapshot> actorAuthorities,
        IReadOnlyDictionary<ZLinkActorId, ZLinkRemoteActorBoundSessionRoute> sealedSessionRoutes,
        IReadOnlyDictionary<ZLinkActorId, SourceActorCapture> actorCaptures,
        IReadOnlyList<ZLinkObjectCapability> requiredCapabilities,
        bool includeSpotTimers
    )
    {
        var participants = new List<ZLinkAggregateRelocationParticipant>(
            checked(actorIds.Count + 1)
        );
        var capturedJobs = ResolveFrozenAcceptedJobs(seal.QueueSeal.QueueSeal.Captured);
        var spotKind = activation.PlacementKind;
        var spotStableType =
            spotKind == ZLinkPlacementObjectKind.InstanceSpot
                ? ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                    spot.Payload.Span,
                    out var instanceAuthority
                )
                    ? instanceAuthority.StableType
                    : throw new ZLinkRelocationDataLostException(
                        "The Instance SPOT authority payload is invalid."
                    )
                : ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    spot.Payload.Span,
                    out var userAuthority
                )
                    ? userAuthority.StableType
                    : throw new ZLinkRelocationDataLostException(
                        "The User SPOT authority payload is invalid."
                    );
        var spotRecovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                spotKey,
                spotKind,
                spot.ObjectGeneration,
                spot.AuthorityOwnerGeneration,
                spot.StoreVersion,
                spotStableType,
                spot.Payload,
                ReadOnlyMemory<byte>.Empty,
                MaintenancePolicy: requiredCapabilities
                    .Single(capability =>
                        capability.ObjectKind == spotKind
                        && StringComparer.Ordinal.Equals(capability.StableType, spotStableType)
                    )
                    .Policy
            )
        );
        participants.Add(
            new ZLinkAggregateRelocationParticipant(
                new ZLinkRelocationParticipantEnvelope(
                    spotKey,
                    spotKind,
                    spot.ObjectGeneration,
                    spot.AuthorityOwnerGeneration,
                    application.SpotState,
                    capturedJobs,
                    includeSpotTimers ? seal.LogicalTimers : [],
                    RecoveryPayload: spotRecovery
                ),
                spot.StoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                spot.Payload,
                ReadOnlyMemory<byte>.Empty
            )
        );

        for (var index = 0; index < actorIds.Count; index++)
        {
            var actorId = actorIds[index];
            var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var actor = actorAuthorities[index];
            var boundRoute = sealedSessionRoutes.TryGetValue(actorKey, out var sealedRoute)
                ? sealedRoute
                : default;
            if (
                !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    actor.Payload.Span,
                    out var actorAuthority
                )
            )
                throw new ZLinkRelocationDataLostException(
                    $"Actor authority '{key.Value}' is invalid."
                );
            var actorRecovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
                new ZLinkCanonicalParticipantRecovery(
                    key,
                    ZLinkPlacementObjectKind.Actor,
                    actor.ObjectGeneration,
                    actor.AuthorityOwnerGeneration,
                    actor.StoreVersion,
                    actorAuthority.StableType,
                    actor.Payload,
                    ReadOnlyMemory<byte>.Empty,
                    MaintenancePolicy: requiredCapabilities
                        .Single(capability =>
                            capability.ObjectKind == ZLinkPlacementObjectKind.Actor
                            && StringComparer.Ordinal.Equals(
                                capability.StableType,
                                actorAuthority.StableType
                            )
                        )
                        .Policy
                )
            );
            participants.Add(
                new ZLinkAggregateRelocationParticipant(
                    new ZLinkRelocationParticipantEnvelope(
                        key,
                        ZLinkPlacementObjectKind.Actor,
                        actor.ObjectGeneration,
                        actor.AuthorityOwnerGeneration,
                        application.ActorStates[actorKey],
                        CreateActorAcceptedJobs(actorCaptures[actorKey], actor.ObjectGeneration),
                        [],
                        RecoveryPayload: actorRecovery
                    )
                    {
                        SessionBinding = ZLinkSessionRelocationWire.CaptureBinding(boundRoute),
                    },
                    actor.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    actor.Payload,
                    ReadOnlyMemory<byte>.Empty
                )
            );
        }
        return participants.ToArray();
    }

    private static IReadOnlyList<ZLinkRelocationQueuedJob> CreateActorAcceptedJobs(
        SourceActorCapture capture,
        ulong objectGeneration
    )
    {
        if (capture.SourceActor.Generation != objectGeneration)
            throw new ZLinkRelocationDataLostException(
                $"Actor '{capture.State.ActorId}' changed ObjectGeneration during aggregate capture."
            );
        return ZLinkStandaloneActorRelocationRuntime
            .CreateAcceptedRecords(capture.CommitBoundary.Frames)
            .OrderBy(static accepted => accepted.Frame.ArrivalIndex)
            .Select(
                (accepted, index) =>
                    new ZLinkRelocationQueuedJob(
                        checked((ulong)index + 1),
                        ZLinkCanonicalActorAcceptedJournal.Encode(accepted, capture.SourceActor)
                    )
            )
            .ToArray();
    }

    private async ValueTask<ZLinkAuthoritySnapshot[]> ReadActorAuthoritiesAsync(
        IReadOnlyList<string> actorIds,
        CancellationToken cancellationToken
    )
    {
        var authorities = new ZLinkAuthoritySnapshot[actorIds.Count];
        for (var first = 0; first < actorIds.Count; first += MaxConcurrentParticipantIo)
        {
            var count = Math.Min(MaxConcurrentParticipantIo, actorIds.Count - first);
            await Task.WhenAll(
                    Enumerable
                        .Range(first, count)
                        .Select(async index =>
                        {
                            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorIds[index]);
                            authorities[index] = await ReadOwnedAsync(key, cancellationToken)
                                .ConfigureAwait(false);
                        })
                )
                .ConfigureAwait(false);
        }
        return authorities;
    }

    internal static IReadOnlyList<ZLinkRelocationQueuedJob> ResolveFrozenAcceptedJobs(
        IReadOnlyList<ZLinkAcceptedWorkRecord> records
    )
    {
        return records
            .Select(record =>
            {
                if (record.State is ZLinkRelocationQueuedJob frozen)
                    return frozen with { AcceptedSequence = record.AcceptedSequence };
                var journal = ZLinkSpotAcceptedJournal.Decode(record.Payload.Span);
                if (journal.RequestSource is not { } source)
                    throw new ZLinkRelocationDataLostException(
                        "Accepted request source fence was not frozen at ingress."
                    );
                return new ZLinkRelocationQueuedJob(record.AcceptedSequence, record.Payload)
                {
                    RequestSource = new ZLinkCanonicalRequestSourceFence(
                        source.OwnerId,
                        source.LeaseGeneration,
                        source.NodeRid.ToHex(),
                        source.NodeGeneration
                    ),
                };
            })
            .OrderBy(static job => job.AcceptedSequence)
            .ToArray();
    }

    private async ValueTask<ZLinkMeshNodeDescriptor> ReadSourceDescriptorAsync(
        string meshName,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkLocationOwnerToken sourceOwner,
        CancellationToken cancellationToken
    )
    {
        var descriptors = await authorityStore
            .ListAllMeshNodesAsync(meshName, cancellationToken)
            .ConfigureAwait(false);
        return descriptors.SingleOrDefault(descriptor =>
                descriptor.Rid == sourceNodeRid
                && descriptor.LifecycleGeneration == sourceNodeGeneration
                && descriptor.OwnerId == sourceOwner.OwnerId
                && descriptor.LeaseGeneration == sourceOwner.LeaseGeneration
            )
            ?? throw new ZLinkRelocationDataLostException(
                "Relocation source descriptor fence changed before canonical capture."
            );
    }

    private static bool SameAcceptedWork(
        IReadOnlyList<ZLinkAcceptedWorkRecord> expected,
        IReadOnlyList<ZLinkAcceptedWorkRecord> actual
    )
    {
        if (expected.Count != actual.Count)
            return false;
        for (var index = 0; index < expected.Count; index++)
            if (
                expected[index].AcceptedSequence != actual[index].AcceptedSequence
                || !expected[index].Payload.Span.SequenceEqual(actual[index].Payload.Span)
            )
                return false;
        return true;
    }

    private async ValueTask<ZLinkAuthoritySnapshot> ReadOwnedAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    )
    {
        var read = await authorityStore
            .ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        return read is ZLinkAuthorityReadResult.Found found
            ? found.Snapshot
            : throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Relocation authority '{key.Value}' is not Ready."
            );
    }

    private sealed class SourceActorCapture(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef sourceActor
    )
    {
        internal ZLinkActorRuntimeState State { get; } = state;
        internal ZLinkBackendActorRef SourceActor { get; } = sourceActor;
        internal ZLinkActorHandoffCommitBoundary CommitBoundary { get; set; }
    }
}
