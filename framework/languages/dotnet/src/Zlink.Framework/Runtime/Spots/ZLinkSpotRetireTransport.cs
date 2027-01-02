using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.Runtime.Spots;

internal sealed record ZLinkCanonicalSpotActorDescriptor(
    string ActorId,
    string StableType,
    byte[] AuthorityPayload
);

internal sealed record ZLinkCanonicalSpotStageContext(
    Guid AggregateId,
    ulong AggregateGeneration,
    ulong TargetAttemptGeneration,
    string MeshName,
    string SourceNodeRid,
    ulong SourceNodeLifecycleGeneration,
    string SourceOwnerId,
    ulong SourceOwnerLeaseGeneration,
    string TargetNodeRid,
    ulong TargetNodeLifecycleGeneration,
    string TargetOwnerId,
    ulong TargetOwnerLeaseGeneration,
    string SpotId,
    string StableType,
    bool InstanceSpot,
    string RelocationReference,
    uint RelocationChecksum,
    ZLinkCanonicalSpotActorDescriptor[] Actors,
    string CoordinatorExpectedAuthorityStoreVersion = ""
);

internal sealed record ZLinkSpotRetireHeldRecord(ulong AcceptedSequence, byte[] Payload);

internal sealed class ZLinkCanonicalRelocationDurablyAbortedException(string message)
    : Exception(message);

/// <summary>
/// Implements both the source service-wire client and target staging journal.
/// Target state is keyed by aggregate fence, so duplicate Stage/Publish/Abort
/// requests are idempotent.
/// </summary>
internal sealed class ZLinkSpotRetireTargetRuntime(
    IServiceProvider services,
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration registration
) : IZLinkSpotRetireTarget
{
    internal static readonly TimeSpan StageRetention = TimeSpan.FromHours(24);
    internal static readonly TimeSpan TombstoneRetention = TimeSpan.FromMinutes(5);
    private readonly ConcurrentDictionary<ZLinkAggregateFence, ITargetStageEntry> _staged = new();
    private readonly ConcurrentQueue<ZLinkAggregateFence> _terminalOrder = new();
    private readonly ConcurrentDictionary<
        ZLinkAggregateFence,
        ZLinkServiceWireCodec.RelocationPrepareRecord
    > _sourceAttempts = new();
    private int _reconciliationRunning;
    private TaskCompletionSource _reconciliationWake = NewReconciliationWake();

    internal IReadOnlyList<TargetStage> ActiveStages =>
        _staged.Values.OfType<TargetStage>().ToArray();

    internal int ActiveStageCount => ActiveStages.Count;

    internal int TerminalTombstoneCount => _staged.Values.OfType<TargetStageTombstone>().Count();

    internal bool TryTrackStage(ZLinkAggregateFence fence, TargetStage stage) =>
        _staged.TryAdd(fence, stage);

    public async ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
        ZLinkSpotRetireInventory inventory,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    ) =>
        await ResolveReservationAsync(inventory, null, selection, cancellationToken)
            .ConfigureAwait(false);

    public async ValueTask<ZLinkSpotRetireReservation?> TryReserveForPreflightAsync(
        ZLinkSpotRetireInventory inventory,
        ZLinkRetirePreflightPlan plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    ) =>
        await ResolveReservationAsync(inventory, plan, selection, cancellationToken)
            .ConfigureAwait(false);

    private async ValueTask<ZLinkSpotRetireReservation?> ResolveReservationAsync(
        ZLinkSpotRetireInventory inventory,
        ZLinkRetirePreflightPlan? plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    )
    {
        var descriptors = await runtime
            .ListRelocationTargetsAsync(inventory.MeshName, selection, cancellationToken)
            .ConfigureAwait(false);
        var kind = inventory.InstanceSpot
            ? ZLinkPlacementObjectKind.InstanceSpot
            : ZLinkPlacementObjectKind.UserSpot;
        var capacity = new ZLinkCapacityVector(
            plan is not null || !inventory.PerActorShell ? inventory.ActorIds.Count : 0,
            1,
            new ZLinkSpotTypeCapacityDelta(kind, inventory.StableType, 1)
        );
        var targets = descriptors
            .Where(candidate => IsCompatibleTarget(candidate, registration, inventory, kind))
            .OrderBy(static candidate => candidate.Rid, ZLinkRoutingIdOrder.Instance)
            .ToArray();
        var target = targets.FirstOrDefault(candidate =>
            plan is null || plan.TryReserve(candidate, capacity)
        );
        if (target is null)
            return null;
        return new ZLinkSpotRetireReservation(
            inventory,
            new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid),
            target.LifecycleGeneration,
            capacity,
            new ZLinkLocationOwnerToken(target.OwnerId, checked((ulong)target.LeaseGeneration))
        );
    }

    internal static bool IsCompatibleTarget(
        ZLinkMeshNodeDescriptor candidate,
        ZLinkFrameworkRegistration source,
        ZLinkSpotRetireInventory inventory,
        ZLinkPlacementObjectKind spotKind
    )
    {
        if (
            source.MaintenanceWave is { } sourceWave
                && StringComparer.Ordinal.Equals(sourceWave, candidate.MaintenanceWave)
            || !HasHeadroom(candidate.Capacity.Actors, inventory.ActorIds.Count)
            || !HasHeadroom(candidate.Capacity.Spots, 1)
            || candidate.ActivationConcurrency.Limit - candidate.ActivationConcurrency.Active < 1
        )
            return false;

        foreach (var required in inventory.RequiredCapabilities)
        {
            var compatible = candidate.ObjectCapabilities.Any(capability =>
                capability.ObjectKind == required.ObjectKind
                && StringComparer.Ordinal.Equals(capability.StableType, required.StableType)
                && capability.Policy == required.Policy
                && (
                    required.Policy != ZLinkObjectMaintenancePolicyKind.Snapshot
                    || capability.HasSnapshotAdapter
                )
            );
            if (!compatible)
                return false;
        }

        var typeCapacity = candidate.Capacity.SpotTypes.SingleOrDefault(capacity =>
            capacity.ObjectKind == spotKind
            && StringComparer.Ordinal.Equals(capacity.StableType, inventory.StableType)
        );
        return typeCapacity is not null
            && HasHeadroom(
                new ZLinkPopulationCapacity(
                    typeCapacity.Active,
                    typeCapacity.Reserved,
                    typeCapacity.Limit
                ),
                1
            );
    }

    internal static ZLinkServiceWireCodec.RelocationObjectRecord CreateCanonicalRelocationObject(
        ZLinkPlacementObjectKind kind,
        string stableType,
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration
    )
    {
        if (
            kind is not (ZLinkPlacementObjectKind.UserSpot or ZLinkPlacementObjectKind.InstanceSpot)
        )
            throw new ArgumentOutOfRangeException(nameof(kind));
        return new ZLinkServiceWireCodec.RelocationObjectRecord(
            (byte)kind,
            kind == ZLinkPlacementObjectKind.InstanceSpot ? stableType : string.Empty,
            spotId,
            objectGeneration,
            kind == ZLinkPlacementObjectKind.InstanceSpot ? 0 : authorityOwnerGeneration
        );
    }

    internal static bool HasHeadroom(ZLinkPopulationCapacity capacity, int required) =>
        required == 0
        || capacity.Limit == 0
        || capacity.Limit - capacity.Active - capacity.Reserved >= required;

    public async ValueTask StageAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkPreparedSpotRetireStaging relocation,
        Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
        Action cutoverTerminal,
        DateTimeOffset deadline,
        CancellationToken cancellationToken
    )
    {
        if (
            runtime
                .GetSpotNodeRuntime(
                    reservation.Inventory.MeshName,
                    reservation.Inventory.SourceNodeRid
                )
                .Node
            is IZLinkBackendCanonicalRelocation canonical
        )
        {
            var spot = relocation.Envelope.Participants.Single(static participant =>
                participant.ObjectKind
                    is ZLinkPlacementObjectKind.UserSpot
                        or ZLinkPlacementObjectKind.InstanceSpot
            );
            var authority = relocation.Participants.Single(participant =>
                participant.Envelope.AuthorityKey == spot.AuthorityKey
            );
            var idBytes = relocation.Envelope.AggregateId.ToByteArray(bigEndian: true);
            var relocationId = new ZLinkServiceWireCodec.RelocationWireId(
                BinaryPrimitives.ReadUInt64BigEndian(idBytes.AsSpan(0, 8)),
                BinaryPrimitives.ReadUInt64BigEndian(idBytes.AsSpan(8, 8))
            );
            if (relocationId.IsEmpty)
                throw new InvalidDataException("Canonical relocation ID is empty.");
            const ulong targetAttemptGeneration = ZLinkAuthorityRelocation.FirstAttempt;
            //  Direct transfer (spec 28 §4.2): encode the captured aggregate
            //  envelope once into source memory and stream it as
            //  relocationState chunks behind command 40.
            var transferPayload = ZLinkRelocationTransferPayload.Create(
                relocation.Envelope,
                registration.Locations.Options.RelocationPayloadChunkLimit
            );
            var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
                relocationId,
                targetAttemptGeneration,
                new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                    reservation.Inventory.SourceOwner.OwnerId,
                    checked((ulong)reservation.Inventory.SourceOwner.LeaseGeneration),
                    reservation.Inventory.SourceNodeRid,
                    reservation.Inventory.SourceNodeLifecycleGeneration,
                    authority.ExpectedStoreVersion
                ),
                new ZLinkServiceWireCodec.RelocationTargetRecord(
                    reservation.TargetDescriptor.Rid,
                    reservation.TargetDescriptorLifecycleGeneration,
                    reservation.TargetOwner.OwnerId,
                    checked((ulong)reservation.TargetOwner.LeaseGeneration)
                ),
                ZLinkRelocationRole.Source,
                CreateCanonicalRelocationObject(
                    spot.ObjectKind,
                    reservation.Inventory.StableType,
                    reservation.Inventory.SpotId,
                    spot.ObjectGeneration,
                    spot.AuthorityOwnerGeneration
                ),
                reservation.Inventory.SourceNodeRid,
                reservation.Inventory.SourceNodeLifecycleGeneration,
                checked((ulong)transferPayload.TotalLength),
                checked((uint)transferPayload.ChunkCount),
                transferPayload.ChecksumCrc32c,
                checked((ulong)registration.ApplicationVersion),
                checked((ulong)deadline.ToUnixTimeMilliseconds())
            );
            var sourceFence = new ZLinkAggregateFence(
                relocation.Envelope.AggregateId,
                relocation.Envelope.AggregateGeneration
            );
            // Source settlement also runs when the PREPARE reply is indeterminate.
            _sourceAttempts[sourceFence] = prepare;
            _ = await canonical
                .PrepareCanonicalRelocationAsync(
                    reservation.TargetDescriptor.Rid,
                    prepare,
                    transferPayload,
                    registration.DefaultRequestTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
            var held = await freezeBoundary().ConfigureAwait(false);
            var data = held.Select(job => new ZLinkServiceWireCodec.RelocationDataRecord(
                    prepare.RelocationId,
                    prepare.TargetAttemptGeneration,
                    prepare.Coordinator,
                    prepare.InitiatorRole,
                    prepare.Object,
                    ZLinkCanonicalSpotRelocationWriter.CreateAcceptedRecord(
                        job,
                        reservation.Inventory.SpotId,
                        spot,
                        reservation.Inventory.SourceNodeRid
                    )
                ))
                .ToArray();
            var cutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
                prepare.RelocationId,
                prepare.TargetAttemptGeneration,
                prepare.Coordinator,
                prepare.InitiatorRole,
                prepare.Object,
                checked((ulong)data.Length),
                ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum(data)
            );
            await ZLinkStandaloneActorRelocationRuntime
                .SubmitBoundaryAsync(
                    canonical,
                    reservation.TargetDescriptor.Rid,
                    data,
                    cutover,
                    cancellationToken,
                    cutoverTerminal
                )
                .ConfigureAwait(false);
            return;
        }
        throw new ZLinkConfigurationException(
            "The MeshNode backend does not support canonical relocation wire commands."
        );
    }

    public async ValueTask<ulong> PublishAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        DateTimeOffset restoreDeadline,
        CancellationToken cancellationToken
    )
    {
        _sourceAttempts.TryGetValue(relocation.Fence, out var prepare);
        return await ReconcilePublishedAuthorityAsync(
                registration.Locations.ResolveStore()
                    ?? throw new ZLinkConfigurationException("Location Store is not registered."),
                reservation,
                relocation,
                prepare?.TargetAttemptGeneration,
                restoreDeadline,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask AbortAsync(ZLinkSpotRetireReservation reservation, ZLinkAggregateFence? fence)
    {
        _ = reservation;
        if (fence is { } exactFence && _sourceAttempts.TryGetValue(exactFence, out var prepare))
            _sourceAttempts.TryRemove(
                new KeyValuePair<
                    ZLinkAggregateFence,
                    ZLinkServiceWireCodec.RelocationPrepareRecord
                >(exactFence, prepare)
            );
        return ValueTask.CompletedTask;
    }

    internal async ValueTask<ulong> ReconcilePublishedAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        ulong? targetAttemptGeneration,
        DateTimeOffset restoreDeadline,
        CancellationToken cancellationToken
    )
    {
        var spot = relocation.Envelope.Participants.Single(static participant =>
            participant.ObjectKind
                is ZLinkPlacementObjectKind.UserSpot
                    or ZLinkPlacementObjectKind.InstanceSpot
        );
        var interval = new ZLinkSourceSettlementInterval(
            registration.Locations.Options.PollingInterval
        );
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ZLinkAuthorityReadResult? read = null;
            try
            {
                read = await store
                    .ReadAuthorityAsync(spot.AuthorityKey, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                // The Store gave no answer; the next read owns the decision.
            }
            if (
                read is ZLinkAuthorityReadResult.Found found
                && found.Snapshot.Allocation.Descriptor == reservation.TargetDescriptor
                && found.Snapshot.Allocation.DescriptorLifecycleGeneration
                    == reservation.TargetDescriptorLifecycleGeneration
                && found.Snapshot.ObjectGeneration == spot.ObjectGeneration
                && found.Snapshot.AuthorityOwnerGeneration > spot.AuthorityOwnerGeneration
                && found.Snapshot.OwnerId == reservation.TargetOwner.OwnerId
                && found.Snapshot.OwnerLeaseGeneration == reservation.TargetOwner.LeaseGeneration
                && (
                    targetAttemptGeneration is { } attemptGeneration
                        && ZLinkAuthorityRelocation.MatchesCommittedTarget(
                            found.Snapshot,
                            relocation.Fence.AggregateId,
                            attemptGeneration
                        )
                    || ZLinkAggregateRelocationCoordinator.IsExactNormalizedTargetAuthority(
                        found.Snapshot,
                        spot,
                        reservation.TargetDescriptor,
                        reservation.TargetDescriptorLifecycleGeneration,
                        reservation.TargetOwner
                    )
                )
            )
                return found.Snapshot.AuthorityOwnerGeneration;
            if (
                read is ZLinkAuthorityReadResult.Missing
                || read is ZLinkAuthorityReadResult.Found changed
                    && (
                        changed.Snapshot.ObjectGeneration != spot.ObjectGeneration
                        || changed.Snapshot.AuthorityOwnerGeneration
                            != spot.AuthorityOwnerGeneration
                        || changed.Snapshot.OwnerId != reservation.Inventory.SourceOwner.OwnerId
                        || changed.Snapshot.OwnerLeaseGeneration
                            != reservation.Inventory.SourceOwner.LeaseGeneration
                    )
            )
                throw new ZLinkRelocationDataLostException(
                    "SPOT relocation authority changed to an unrelated owner."
                );
            if (
                runtime?.LocationLifecycle is { } lifecycle
                && !lifecycle.IsOwnerLeaseValid(reservation.Inventory.SourceOwner)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "The source owner lease expired before SPOT relocation settled.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            // Location runtime §10 and relocation flow §4.2: from the Restore deadline on, or
            // immediately when the attempt failed before relay-ready, the source settles with its
            // Preserve fence on the authority row that the target commit expects.
            if (
                (
                    relocation.PreserveImmediately
                    || registration.TimeProvider.GetUtcNow() >= restoreDeadline
                )
                && read is ZLinkAuthorityReadResult.Found { Snapshot: { } source }
                && await PreserveAsync(source).ConfigureAwait(false)
            )
                throw new ZLinkCanonicalRelocationDurablyAbortedException(
                    "The source Preserve fence won before the target commit."
                );
            await Task.Delay(interval.Next(), registration.TimeProvider, cancellationToken)
                .ConfigureAwait(false);
        }

        async ValueTask<bool> PreserveAsync(ZLinkAuthoritySnapshot source)
        {
            try
            {
                return await TryPreserveSourceAsync(
                        store,
                        runtime,
                        spot.AuthorityKey,
                        source,
                        reservation.Inventory.SourceOwner,
                        relocation.Fence,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                return false;
            }
        }
    }

    /// <summary>
    /// Location runtime §6.1/§10: the source keeps the authority and ends this relocation in one
    /// write, so no later target commit can win. False means that the row changed first (including
    /// ownership moving away from <paramref name="expectedSourceOwner"/>) and the caller reads it
    /// again. When <paramref name="source"/> is still owned by
    /// <paramref name="expectedSourceOwner"/> and <c>Relocation</c> is already <c>null</c>
    /// (for example after an aborted aggregate is hidden per §8.2), the source already kept
    /// ownership and this returns <c>true</c>.
    /// </summary>
    internal static async ValueTask<bool> TryPreserveSourceAsync(
        IZLinkLocationRepository store,
        ZLinkFrameworkRuntime? runtime,
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot source,
        ZLinkLocationOwnerToken expectedSourceOwner,
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    )
    {
        if (
            source.OwnerId != expectedSourceOwner.OwnerId
            || source.OwnerLeaseGeneration != expectedSourceOwner.LeaseGeneration
        )
            return false;
        if (source.Relocation is null)
            return true;
        if (
            source.Relocation is not { } progress
            || progress.RelocationId != fence.AggregateId
            || progress.Phase
                is not (
                    Pb.RelocationPhase.Preparing
                    or Pb.RelocationPhase.Captured
                    or Pb.RelocationPhase.Prepared
                    or Pb.RelocationPhase.Aborted
                )
        )
            throw new ZLinkRelocationDataLostException(
                "SPOT relocation progress changed before the source Preserve."
            );
        if (progress.Phase == Pb.RelocationPhase.Aborted)
            return true;
        var result = await store
            .CompareExchangeAuthorityAsync(
                key,
                source.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    source.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    Relocation = progress with { Phase = Pb.RelocationPhase.Aborted },
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
        {
            if (runtime is not null)
                await runtime.RecordAuthorityWriteAsync(key, stored.Snapshot).ConfigureAwait(false);
            return true;
        }
        // An ended aggregate can leave its mark on the row, and the row takes no write until
        // the mark is gone.
        await ReleaseEndedAggregateAsync(store, fence, cancellationToken).ConfigureAwait(false);
        return false;
    }

    /// <summary>
    /// Clears what the aggregate left in the Store. The authority row alone decides the
    /// relocation, so the answer is not used.
    /// </summary>
    internal static async ValueTask ReleaseEndedAggregateAsync(
        IZLinkLocationRepository store,
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    )
    {
        try
        {
            _ = await store.AbortAggregateAsync(fence, cancellationToken).ConfigureAwait(false);
        }
        catch (ZLinkRelocationDataLostException exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("spot-relocation-aggregate-release", exception);
        }
    }

    public ValueTask RelayCommittedAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        IReadOnlyList<ZLinkAcceptedWorkRecord> held,
        CancellationToken cancellationToken
    )
    {
        return CompleteCanonicalSourceAsync(reservation, relocation, held, cancellationToken);
    }

    private ValueTask CompleteCanonicalSourceAsync(
        ZLinkSpotRetireReservation reservation,
        ZLinkAggregateRelocationPublished relocation,
        IReadOnlyList<ZLinkAcceptedWorkRecord> held,
        CancellationToken cancellationToken
    )
    {
        _ = reservation;
        _ = held;
        _ = cancellationToken;
        if (!_sourceAttempts.TryGetValue(relocation.Fence, out var prepare))
            return ValueTask.CompletedTask;
        _sourceAttempts.TryRemove(
            new KeyValuePair<ZLinkAggregateFence, ZLinkServiceWireCodec.RelocationPrepareRecord>(
                relocation.Fence,
                prepare
            )
        );
        return ValueTask.CompletedTask;
    }

    internal static void ValidateHeldRecords(IReadOnlyList<ZLinkSpotRetireHeldRecord> records)
    {
        long bytes = 0;
        ulong previous = 0;
        foreach (var record in records)
        {
            if (record.AcceptedSequence == 0 || record.AcceptedSequence <= previous)
                throw new InvalidDataException(
                    "Held Spot ingress sequences must be strictly increasing."
                );
            previous = record.AcceptedSequence;
            bytes = checked(bytes + record.Payload.LongLength);
        }
    }

    internal static byte[] ComputeStageRequestDigest(ZLinkCanonicalSpotStageContext request)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Append(request.AggregateId.ToString("N"));
        Append(request.AggregateGeneration.ToString());
        Append(request.TargetAttemptGeneration.ToString());
        Append(request.MeshName);
        Append(request.SourceNodeRid);
        Append(request.SourceNodeLifecycleGeneration.ToString());
        Append(request.SourceOwnerId);
        Append(request.SourceOwnerLeaseGeneration.ToString());
        Append(request.TargetNodeRid);
        Append(request.TargetNodeLifecycleGeneration.ToString());
        Append(request.TargetOwnerId);
        Append(request.TargetOwnerLeaseGeneration.ToString());
        Append(request.SpotId);
        Append(request.StableType);
        Append(request.InstanceSpot ? "1" : "0");
        Append(request.RelocationReference);
        Append(request.RelocationChecksum.ToString());
        Append(request.CoordinatorExpectedAuthorityStoreVersion);
        Span<byte> payloadLength = stackalloc byte[4];
        foreach (var actor in request.Actors)
        {
            Append(actor.ActorId);
            Append(actor.StableType);
            BinaryPrimitives.WriteInt32BigEndian(payloadLength, actor.AuthorityPayload.Length);
            hash.AppendData(payloadLength);
            hash.AppendData(actor.AuthorityPayload);
        }
        return hash.GetHashAndReset();

        void Append(string value)
        {
            var bytes = Encoding.UTF8.GetBytes(value);
            Span<byte> length = stackalloc byte[4];
            BinaryPrimitives.WriteInt32BigEndian(length, bytes.Length);
            hash.AppendData(length);
            hash.AppendData(bytes);
        }
    }

    internal async ValueTask StageCanonicalInboundAsync(
        string targetMeshName,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        var context = await ReadStageContextAsync(
                targetMeshName,
                prepare,
                envelope,
                cancellationToken
            )
            .ConfigureAwait(false);
        await StageCanonicalInboundAsync(context, envelope, sourceNodeRid, cancellationToken, null)
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkCanonicalSpotStageContext> ReadStageContextAsync(
        string targetMeshName,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        CancellationToken cancellationToken
    )
    {
        if (string.IsNullOrWhiteSpace(targetMeshName))
            throw new ArgumentException("Target MeshName is required.", nameof(targetMeshName));
        if (prepare.Object.Kind == 1)
            throw new InvalidOperationException(
                "Standalone Actor relocation must be handled by the Actor maintenance owner."
            );
        //  Spec 28 §4.3: the aggregate envelope arrived over relocationState
        //  chunks and was verified before this call — no store handoff read.
        var stableType = await ResolveCanonicalSpotStableTypeAsync(prepare, cancellationToken)
            .ConfigureAwait(false);
        var isInstance = prepare.Object.Kind == (byte)ZLinkPlacementObjectKind.InstanceSpot;
        var resolvedMeshName = targetMeshName;
        var isShell =
            isInstance
            || registration.SpotNodes.Values.Any(node =>
                (node.SpotMeshChannelName ?? node.SpotNodeName) == resolvedMeshName
                && node.EffectiveRoutingId == prepare.Target.NodeRid
                && node.SpotRelocations.TryGetValue(stableType, out var spot)
                && node.UserSpotFactoryOptions.TryGetValue(spot.InstanceType, out var options)
                && options.ExecutionMode == ZLinkUserSpotExecutionMode.PerActor
            );
        ZLinkCanonicalSpotActorDescriptor[] actors = isShell
            ? []
            : await ReadCanonicalActorInventoryAsync(prepare, cancellationToken)
                .ConfigureAwait(false);
        return new ZLinkCanonicalSpotStageContext(
            envelope.AggregateId,
            envelope.AggregateGeneration,
            prepare.TargetAttemptGeneration,
            runtime
                .GetSpotNodeRuntime(resolvedMeshName, prepare.Target.NodeRid)
                .Node.MeshStatus()
                .MeshName,
            prepare.SourceNodeRid.ToHex(),
            prepare.SourceNodeGeneration,
            prepare.Coordinator.OwnerId,
            prepare.Coordinator.LeaseGeneration,
            prepare.Target.NodeRid.ToHex(),
            prepare.Target.NodeGeneration,
            prepare.Target.OwnerId,
            prepare.Target.OwnerLeaseGeneration,
            prepare.Object.ObjectId,
            stableType,
            isInstance,
            string.Empty,
            prepare.PayloadChecksumCrc32c,
            actors,
            prepare.Coordinator.ExpectedAuthorityStoreVersion
        );
    }

    internal async ValueTask StageCanonicalInboundAsync(
        ZLinkCanonicalSpotStageContext context,
        ZLinkRelocationEnvelope envelope,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken,
        ZLinkTargetPreparation? claim
    )
    {
        var staged = await StageInboundAsync(
                context,
                envelope,
                sourceNodeRid,
                cancellationToken,
                claim
            )
            .ConfigureAwait(false);
        if (!staged)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Canonical target staging was rejected.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private async ValueTask<ZLinkCanonicalSpotActorDescriptor[]> ReadCanonicalActorInventoryAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        CancellationToken cancellationToken
    )
    {
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var actors = new List<ZLinkCanonicalSpotActorDescriptor>();
        ZLinkAuthorityScanCursor? cursor = null;
        do
        {
            var scan = await store
                .ListAuthoritiesAsync(
                    ZLinkAuthorityKeyCodec.Prefix(ZLinkAuthorityKeyKind.Actor),
                    cursor,
                    ZLinkPageRequestPolicy.MaximumPageSize,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (scan is not ZLinkAuthorityScanResult.Page page)
                throw new ZLinkRelocationDataLostException(
                    "Actor authority scan expired during relocation."
                );
            foreach (var authority in page.Value.Items)
                if (
                    ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        authority.Snapshot.Payload.Span,
                        out var actor
                    )
                    && actor.CurrentSpotId == prepare.Object.ObjectId
                    && actor.CurrentSpotGeneration == prepare.Object.ObjectGeneration
                    && actor.NodeRid == prepare.SourceNodeRid
                    && actor.NodeGeneration == prepare.SourceNodeGeneration
                )
                    actors.Add(
                        new ZLinkCanonicalSpotActorDescriptor(
                            actor.ActorId,
                            actor.StableType,
                            authority.Snapshot.Payload.ToArray()
                        )
                    );
            cursor = page.Value.NextCursor;
        } while (cursor is not null);
        return actors
            .OrderBy(
                static actor => ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId).Value,
                StringComparer.Ordinal
            )
            .ToArray();
    }

    private async ValueTask<string> ResolveCanonicalSpotStableTypeAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        CancellationToken cancellationToken
    )
    {
        if (prepare.Object.Kind == (byte)ZLinkPlacementObjectKind.InstanceSpot)
            return prepare.Object.StableType;

        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(prepare.Object.ObjectId);
        var read = await authorityStore
            .ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var source
            )
            || source.SpotId != prepare.Object.ObjectId
            || string.IsNullOrEmpty(source.StableType)
        )
            throw new ZLinkRelocationDataLostException(
                "Canonical User SPOT relocation source authority is invalid."
            );
        return source.StableType;
    }

    internal void ScheduleCanonicalCutoverWarning(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        var fence = ZLinkAggregateInventory.RelocationFence(
            DecodeRelocationId(prepare.RelocationId)
        );
        if (FindWireStage(fence, prepare.TargetAttemptGeneration) is { } stage)
            _ = stage.RunCanonicalCutoverWarningAsync(() =>
                RunCanonicalCutoverWarningAsync(prepare)
            );
    }

    internal async ValueTask AbortCanonicalPreparedTargetAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId sourceNodeRid
    )
    {
        var fence = ZLinkAggregateInventory.RelocationFence(
            DecodeRelocationId(prepare.RelocationId)
        );
        if (
            FindWireStage(fence, prepare.TargetAttemptGeneration) is not { } stage
            || stage.SourceNodeRid != sourceNodeRid
            || Volatile.Read(ref stage.AuthorityPublished) != 0
            || Volatile.Read(ref stage.Published) != 0
            || !_staged.TryRemove(
                new KeyValuePair<ZLinkAggregateFence, ITargetStageEntry>(fence, stage)
            )
        )
            return;
        try
        {
            await AbortTargetStageAsync(stage).ConfigureAwait(false);
            stage.Terminal.TrySetResult();
        }
        catch (Exception error)
        {
            stage.Terminal.TrySetException(error);
            throw;
        }
    }

    private async Task ObservePreviousAsync(ZLinkAggregateFence fence, TargetStage stage)
    {
        var token = runtime.ForceStopToken;
        await stage.PublishGate.WaitAsync(token).ConfigureAwait(false);
        try
        {
            if (
                stage.Terminal.Task.IsCompleted
                || Volatile.Read(ref stage.AuthorityPublished) != 0
                || !ReferenceEquals(_staged.GetValueOrDefault(fence), stage)
            )
                return;
            var store = registration.Locations.ResolveStore()!;
            foreach (var participant in stage.Envelope.Participants)
            {
                var reading = await ReadStageFenceAsync(stage, store, token, participant)
                    .ConfigureAwait(false);
                if (reading == ZLinkRelocationTargetFenceReading.TargetCommitted)
                    return;
                if (reading == ZLinkRelocationTargetFenceReading.FenceChanged)
                {
                    await EndUnverifiedTargetAsync(fence, stage, fenceSettled: true)
                        .ConfigureAwait(false);
                    return;
                }
            }
        }
        catch (Exception error) when (ZLinkLocationStoreFailure.IsIndeterminate(error, token))
        {
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-target-fence", error);
        }
        finally
        {
            stage.PublishGate.Release();
        }
    }

    /// <summary>
    /// Relocation flow §4.4: <c>RelocationCutoverWaitTimeout</c> is only a
    /// Warning threshold. The target records <c>cutover_timeout</c> and keeps
    /// waiting for the verified cutover or the authority settlement; it never
    /// starts the CAS or dispatch from this timer.
    /// </summary>
    private async Task RunCanonicalCutoverWarningAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            runtime.ShutdownToken,
            runtime.ForceStopToken
        );
        var cancellationToken = stop.Token;
        try
        {
            await Task.Delay(
                    registration.Locations.Options.RelocationCutoverWaitTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }
        var fence = ZLinkAggregateInventory.RelocationFence(
            DecodeRelocationId(prepare.RelocationId)
        );
        if (
            FindWireStage(fence, prepare.TargetAttemptGeneration) is not { } stage
            || Volatile.Read(ref stage.AuthorityPublished) != 0
        )
            return;
        ZLinkFrameworkDebugLog.SpotDiscovery($"cutover_timeout object=spot");
        ZLinkRuntimeMetrics.RecordRelocationCutoverTimeout(
            prepare.Object.Kind == (byte)ZLinkPlacementObjectKind.InstanceSpot
                ? ZLinkRuntimeMetrics.NormalizedInstanceSpotKind
                : ZLinkRuntimeMetrics.NormalizedUserSpotKind
        );
        //  Location runtime §10: from here the target also reads its source
        //  fence. Only a confirmed source Preserve (the fence moved to another
        //  owner) or the end of the target's own lease discards the staging;
        //  elapsed time alone never does.
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        try
        {
            while (
                _staged.TryGetValue(fence, out var current)
                && ReferenceEquals(current, stage)
                && Volatile.Read(ref stage.AuthorityPublished) == 0
            )
            {
                //  The publish gate orders this read after any running target
                //  commit of the same stage, so the target never reads its own
                //  commit in progress as a moved fence.
                await stage.PublishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    var settled =
                        Volatile.Read(ref stage.AuthorityPublished) == 0
                        && (
                            !IsStageOwnerLeaseValid(stage)
                            || await ReadStageFenceAsync(stage, authorityStore, cancellationToken)
                                .ConfigureAwait(false)
                                == ZLinkRelocationTargetFenceReading.FenceChanged
                        );
                    if (await EndUnverifiedTargetAsync(fence, stage, settled).ConfigureAwait(false))
                        return;
                }
                catch (Exception error)
                    when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
                {
                    // The staging stays until the Store answers.
                    ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-target-fence", error);
                }
                finally
                {
                    stage.PublishGate.Release();
                }
                await Task.Delay(registration.Locations.Options.PollingInterval, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ZLinkRelocationDataLostException exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-target-fence", exception);
        }
    }

    internal async ValueTask InitializeRelocatedTargetAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        if (stage.Spot.Existing)
            return;

        // PublishGate serializes publication attempts. Only the wait belongs to the caller.
        stage.RelocatedInitialization ??= stage
            .Spot.Activation.InitializeRelocatedSpotAsync(
                stage.TargetAdmissionSeal,
                runtime.ForceStopToken
            )
            .AsTask();
        await stage.RelocatedInitialization.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask DrainTargetAttemptsAsync(CancellationToken forceStopToken)
    {
        StopPendingNormalizations();
        foreach (var pair in _staged.ToArray())
        {
            if (pair.Value is not TargetStage stage)
                continue;
            await stage.PublishGate.WaitAsync().ConfigureAwait(false);
            try
            {
                if (stage.PendingNormalization is not null)
                {
                    StopNormalization(stage);
                    continue;
                }
                if (
                    await EndUnverifiedTargetAsync(pair.Key, stage, fenceSettled: false)
                        .ConfigureAwait(false)
                )
                    continue;

                try
                {
                    await stage.WaitForAdmittedWorkAsync(forceStopToken).ConfigureAwait(false);
                    await CompleteInboundThenNormalizeCoreAsync(stage, forceStopToken)
                        .ConfigureAwait(false);
                    if (stage.PendingNormalization is not null)
                        StopNormalization(stage);
                }
                catch (OperationCanceledException) when (forceStopToken.IsCancellationRequested)
                {
                    // The activation owns published work and its bounded teardown.
                    // Finish the local attempt without changing published authority.
                    if (_staged.TryRemove(pair))
                        stage.Terminal.TrySetCanceled(forceStopToken);
                }
            }
            finally
            {
                stage.PublishGate.Release();
            }
        }
    }

    // Common relocation §4.4: this decision runs under the stage publish gate,
    // before verification. An in-flight CAS owns that gate through publication.
    private async ValueTask<bool> EndUnverifiedTargetAsync(
        ZLinkAggregateFence fence,
        TargetStage stage,
        bool fenceSettled
    )
    {
        if (!_staged.TryGetValue(fence, out var current) || !ReferenceEquals(current, stage))
            return true;
        if (Volatile.Read(ref stage.AuthorityPublished) != 0)
            return false;
        if (runtime.DrainAdmission.IsTerminallySealed)
        {
            return await AbortLocalTargetStageAsync(fence, stage).ConfigureAwait(false);
        }
        return fenceSettled
            && await DiscardUnpublishedStageAsync(fence, stage).ConfigureAwait(false);
    }

    /// <summary>
    /// Discards an unpublished target staging after its authority settled
    /// against this target: a source abort, a confirmed source Preserve, a
    /// definitive commit conflict, or the end of the target lease.
    /// </summary>
    private ValueTask<bool> DiscardUnpublishedStageAsync(
        ZLinkAggregateFence fence,
        TargetStage stage
    ) =>
        RunStageAbortCleanupAsync(
            fence,
            stage,
            () => TryCompleteStage(fence, stage, TargetStageTerminalOutcome.Aborted)
        );

    private ValueTask<bool> RunStageAbortCleanupAsync(
        ZLinkAggregateFence fence,
        TargetStage stage,
        Func<bool> remove
    )
    {
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        return stage.RunAbortCleanupAsync(() =>
            TryCleanupExpiredStageAsync(
                stage,
                forceStopToken => ConfirmStageAuthorityAsync(stage, forceStopToken),
                forceStopToken => ReleaseEndedAggregateAsync(authorityStore, fence, forceStopToken),
                remove,
                () => runtime.AbortInboundSpotAggregateAsync(stage),
                () => runtime.ForceStopToken
            )
        );
    }

    internal ValueTask AppendCanonicalInboundDataAsync(
        ZLinkServiceWireCodec.RelocationDataRecord data,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var stage = RequireWireStage(
            data.RelocationId,
            data.TargetAttemptGeneration,
            data.Coordinator,
            data.SenderRole,
            data.Object,
            sourceNodeRid,
            WireCommand.RelocationData
        );
        return stage.AppendCanonicalInboundDataAsync(data);
    }

    internal async ValueTask CutoverCanonicalInboundAsync(
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        TargetStage stage;
        try
        {
            stage = RequireWireStage(
                cutover.RelocationId,
                cutover.TargetAttemptGeneration,
                cutover.Coordinator,
                cutover.SenderRole,
                cutover.Object,
                sourceNodeRid,
                WireCommand.RelocationCutover
            );
        }
        catch (ZLinkFrameworkException exception)
            when (exception.Kind == ZLinkFrameworkErrorKind.NotFound)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"late_cutover object=spot reason=no_prepared_target"
            );
            return;
        }

        var fence = ZLinkAggregateInventory.RelocationFence(
            DecodeRelocationId(cutover.RelocationId)
        );
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            runtime.ForceStopToken
        );
        cancellationToken = stop.Token;
        await stage.PublishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (
                await EndUnverifiedTargetAsync(fence, stage, fenceSettled: false)
                    .ConfigureAwait(false)
            )
                return;
            if (Volatile.Read(ref stage.AuthorityPublished) != 0)
                return;
            stage.ValidateBoundary(cutover);
            try
            {
                await CommitWireTargetAggregateAsync(stage, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (error
                        is ZLinkRelocationTargetSettledException
                            or ZLinkRelocationReplyBatchLimitException
                )
            {
                _ = await DiscardUnpublishedStageAsync(fence, stage).ConfigureAwait(false);
                if (error is ZLinkRelocationReplyBatchLimitException reservation)
                    throw reservation.ToFrameworkException();
                throw;
            }
            var resumeStartedTimestamp = Stopwatch.GetTimestamp();
            if (
                !await CompleteInboundThenNormalizeCoreAsync(
                        stage,
                        cancellationToken,
                        () =>
                            ZLinkRuntimeMetrics.RecordRelocationTargetResume(
                                Stopwatch.GetElapsedTime(resumeStartedTimestamp),
                                cutover.Object.Kind == (byte)ZLinkPlacementObjectKind.InstanceSpot
                                    ? ZLinkRuntimeMetrics.NormalizedInstanceSpotKind
                                    : ZLinkRuntimeMetrics.NormalizedUserSpotKind
                            )
                    )
                    .ConfigureAwait(false)
            )
                throw new ZLinkRelocationDataLostException(
                    "Canonical target authority differs from its staged publication."
                );
        }
        finally
        {
            stage.PublishGate.Release();
        }
        // Publication is already settled. Report a failed replay to the
        // cutover owner without making the stage terminal depend on a send.
        await stage.WaitForAdmittedWorkAsync(cancellationToken).ConfigureAwait(false);
    }

    private TargetStage? FindWireStage(ZLinkAggregateFence fence, ulong attempt) =>
        _staged.TryGetValue(fence, out var entry)
        && entry is TargetStage stage
        && stage.TargetAttemptGeneration == attempt
            ? stage
            : null;

    private TargetStage RequireWireStage(
        ZLinkServiceWireCodec.RelocationWireId relocationId,
        ulong targetAttemptGeneration,
        ZLinkServiceWireCodec.RelocationCoordinatorFence coordinator,
        ZLinkRelocationRole senderRole,
        ZLinkServiceWireCodec.RelocationObjectRecord relocationObject,
        RoutingId sourceNodeRid,
        WireCommand command
    )
    {
        var fence = ZLinkAggregateInventory.RelocationFence(DecodeRelocationId(relocationId));
        if (FindWireStage(fence, targetAttemptGeneration) is not { } stage)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Command {(byte)command} has no prepared target.",
                ZLinkRetryAdvice.DoNotRetry
            );
        var spot = stage.SpotParticipant;
        var expectedKind = checked((byte)spot.ObjectKind);
        var expectedStableType =
            spot.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                ? stage.StableType
                : string.Empty;
        var expectedAuthorityOwnerGeneration =
            spot.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                ? 0UL
                : spot.AuthorityOwnerGeneration;
        if (
            senderRole != ZLinkRelocationRole.Source
            || stage.SourceNodeRid != sourceNodeRid
            || coordinator.NodeRid != sourceNodeRid
            || coordinator.NodeGeneration != stage.SourceNodeLifecycleGeneration
            || !StringComparer.Ordinal.Equals(coordinator.OwnerId, stage.SourceOwner.OwnerId)
            || coordinator.LeaseGeneration != checked((ulong)stage.SourceOwner.LeaseGeneration)
            || stage.CoordinatorExpectedAuthorityStoreVersion.Length != 0
                && !StringComparer.Ordinal.Equals(
                    coordinator.ExpectedAuthorityStoreVersion,
                    stage.CoordinatorExpectedAuthorityStoreVersion
                )
            || relocationObject.Kind != expectedKind
            || !StringComparer.Ordinal.Equals(relocationObject.StableType, expectedStableType)
            || !StringComparer.Ordinal.Equals(
                relocationObject.ObjectId,
                stage.Spot.Activation.SpotId
            )
            || relocationObject.ObjectGeneration != spot.ObjectGeneration
            || relocationObject.ExpectedAuthorityOwnerGeneration != expectedAuthorityOwnerGeneration
        )
            throw new InvalidDataException(
                $"Command {(byte)command} changed its prepared SPOT attempt."
            );
        return stage;
    }

    private async ValueTask CommitWireTargetAggregateAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var targetOwner =
            runtime.LocationLifecycle?.OwnerToken
            ?? throw new ZLinkConfigurationException("The target owner lease is not established.");
        var participants = stage
            .Envelope.Participants.Select(state =>
            {
                var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
                    stage.SourceRecoveries[state.AuthorityKey].Span
                );
                return new ZLinkAggregateRelocationParticipant(
                    state with
                    {
                        RecoveryPayload = stage.SourceRecoveries[state.AuthorityKey],
                    },
                    recovery.ExpectedStoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    recovery.AuthorityPayload,
                    recovery.MembershipMutation
                );
            })
            .ToArray();
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            runtime.ErrorSink,
            authorityStore
        );
        var request = new ZLinkAggregateRelocationRequest(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration,
            stage.TargetAttemptGeneration,
            participants,
            new ZLinkMeshNodeDescriptorKey(stage.TargetMeshName, stage.Node.Node.RoutingId),
            stage.TargetNodeLifecycleGeneration,
            new ZLinkCapacityVector(0, 0, null),
            targetOwner,
            new ZLinkAuthorityRelocation.CoordinatorFence(
                stage.SourceNodeRid.ToHex(),
                stage.SourceNodeLifecycleGeneration,
                stage.SourceOwner.OwnerId,
                checked((ulong)stage.SourceOwner.LeaseGeneration),
                stage.CoordinatorExpectedAuthorityStoreVersion.Length == 0
                    ? participants
                        .Single(participant =>
                            participant.Envelope.AuthorityKey == stage.SpotParticipant.AuthorityKey
                        )
                        .ExpectedStoreVersion
                    : stage.CoordinatorExpectedAuthorityStoreVersion
            ),
            stage.Envelope
        )
        {
            AcceptedReplies = ZLinkFrameworkRuntime.AcceptedAggregateReplies(stage),
        };
        //  Location runtime §10: the target owns its whole-unit NewOwner
        //  commit. It resubmits the same request (same RelocationId and
        //  expected source StoreVersion) after an indeterminate result while
        //  its owner lease is valid. A definitive conflict, a changed source
        //  fence (source Preserve or another owner) or the end of the target
        //  lease ends the attempt, and the caller discards the staging.
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsStageOwnerLeaseValid(stage))
                throw new ZLinkRelocationTargetSettledException(
                    "The relocation target owner lease ended before its authority commit was confirmed."
                );
            try
            {
                var fence = new ZLinkAggregateFence(
                    stage.Envelope.AggregateId,
                    stage.Envelope.AggregateGeneration
                );
                _ = await coordinator
                    .PublishAsync(
                        request,
                        cancellationToken,
                        canAdoptNormalizedTarget: () => IsStageActiveForAdoption(fence, stage)
                    )
                    .ConfigureAwait(false);
                return;
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                //  Indeterminate: the same key and expected version are read
                //  again before any resubmission (location runtime §10).
                switch (
                    await ReadStageFenceAsync(stage, authorityStore, cancellationToken)
                        .ConfigureAwait(false)
                )
                {
                    case ZLinkRelocationTargetFenceReading.TargetCommitted:
                        return;
                    case ZLinkRelocationTargetFenceReading.FenceChanged:
                        throw new ZLinkRelocationTargetSettledException(
                            "The relocation target authority commit lost its expected source fence.",
                            error
                        );
                }
            }
            await Task.Delay(registration.Locations.Options.PollingInterval, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private bool IsStageActiveForAdoption(ZLinkAggregateFence fence, TargetStage stage) =>
        stage.IsActiveForAdoption(_staged, fence);

    private bool IsStageOwnerLeaseValid(TargetStage stage) =>
        runtime.LocationLifecycle?.IsOwnerLeaseValid(stage.TargetOwner) == true;

    /// <summary>
    /// Reads the Spot participant's source fence: the exact StoreVersion the
    /// whole-unit NewOwner commit expects (its source recovery record).
    /// </summary>
    private ValueTask<ZLinkRelocationTargetFenceReading> ReadStageFenceAsync(
        TargetStage stage,
        IZLinkLocationRepository authorityStore,
        CancellationToken cancellationToken,
        ZLinkRelocationParticipantEnvelope? participant = null
    )
    {
        var spot = participant ?? stage.SpotParticipant;
        var expectedVersion = ZLinkCanonicalParticipantRecoveryCodec
            .Decode(stage.SourceRecoveries[spot.AuthorityKey].Span)
            .ExpectedStoreVersion;
        var targetOwner = stage.TargetOwner;
        var inventory = Convert.ToHexString(stage.Envelope.InventoryDigest.Span).ToLowerInvariant();
        return ZLinkRelocationTargetFence.ReadAsync(
            authorityStore,
            spot.AuthorityKey,
            current =>
                current.Relocation is { } capture
                    ? capture.SourceInventorySha256 == inventory
                        && capture.HoldsRestoreSource(
                            stage.Envelope.AggregateId,
                            current,
                            new(
                                stage.SourceNodeRid.ToHex(),
                                stage.SourceNodeLifecycleGeneration,
                                stage.SourceOwner.OwnerId,
                                checked((ulong)stage.SourceOwner.LeaseGeneration)
                            ),
                            expectedVersion
                        )
                        && (
                            capture.Target is null
                            || capture.Target
                                == new ZLinkAuthorityRelocation.TargetFence(
                                    stage.Node.Node.RoutingId.ToHex(),
                                    stage.TargetNodeLifecycleGeneration,
                                    targetOwner.OwnerId,
                                    checked((ulong)targetOwner.LeaseGeneration),
                                    stage.TargetAttemptGeneration
                                )
                        )
                    : current.StoreVersion == expectedVersion,
            current => MatchesStageAuthority(stage, spot, current, targetOwner, inventory),
            cancellationToken
        );
    }

    private static Guid DecodeRelocationId(ZLinkServiceWireCodec.RelocationWireId relocationId)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes[..8], relocationId.High);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], relocationId.Low);
        return new Guid(bytes, bigEndian: true);
    }

    private async ValueTask<bool> CompleteInboundThenNormalizeCoreAsync(
        TargetStage stage,
        CancellationToken cancellationToken,
        Action? dispatchOpened = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!await ConfirmStageAuthorityAsync(stage, cancellationToken).ConfigureAwait(false))
            return false;

        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"aggregate_target_publication_completed aggregate={stage.Envelope.AggregateId:N}"
        );
        if (Volatile.Read(ref stage.AdmissionOpened) == 0)
            await FinalizeStageCoreAsync(stage, cancellationToken).ConfigureAwait(false);
        stage.PendingNormalization ??= PendingParticipants(stage);
        if (stage.Envelope.IsCanonicalStream)
        {
            foreach (var actor in stage.ActorStates)
                actor.Handoff.OpenTransferredActorDispatch(
                    stage.Envelope.AggregateId.ToString("N")
                );
        }
        dispatchOpened?.Invoke();
        runtime.ScheduleRelocationSessionRouteConvergence(stage);
        if (ShouldStopNormalization(stage))
            StopNormalization(stage);
        else
            ScheduleReconciliation();
        return true;
    }

    private static Queue<ZLinkAuthorityKey> PendingParticipants(TargetStage stage) =>
        new(stage.Envelope.Participants.Select(participant => participant.AuthorityKey).Distinct());

    private static void CompleteActorReplay(
        TargetStage stage,
        ZLinkFrameworkErrorKind? failure = null
    )
    {
        var handoffId = stage.Envelope.AggregateId.ToString("N");
        foreach (var actor in stage.ActorStates)
            actor.Handoff.TryCompleteTransferredActorReplay(handoffId, failure);
    }

    private void FinishPublication(TargetStage stage)
    {
        CompleteActorReplay(stage);
        CompleteStage(stage, TargetStageTerminalOutcome.Completed);
    }

    internal async ValueTask<bool> StageInboundAsync(
        ZLinkCanonicalSpotStageContext request,
        ZLinkRelocationEnvelope transferredEnvelope,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken,
        ZLinkTargetPreparation? claim = null
    )
    {
        await CleanupExpiredAsync().ConfigureAwait(false);
        if (sourceNodeRid.ToHex() != request.SourceNodeRid)
            return false;
        var targetNode = runtime.GetSpotNodeRuntime(
            request.MeshName,
            RoutingId.FromHex(request.TargetNodeRid)
        );
        var targetStatus = targetNode.Node.MeshStatus();
        var localOwner = runtime.LocationLifecycle?.OwnerToken;
        if (
            request.SourceNodeLifecycleGeneration == 0
            || request.SourceOwnerLeaseGeneration == 0
            || string.IsNullOrWhiteSpace(request.SourceOwnerId)
            || targetStatus.MeshName != request.MeshName
            || targetStatus.RoutingId.ToHex() != request.TargetNodeRid
            || targetStatus.LifecycleGeneration != request.TargetNodeLifecycleGeneration
            || localOwner is not { } exactLocalOwner
            || exactLocalOwner.OwnerId != request.TargetOwnerId
            || exactLocalOwner.LeaseGeneration != checked((long)request.TargetOwnerLeaseGeneration)
        )
            return false;
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        if (_staged.TryGetValue(fence, out var existing))
        {
            if (existing is TargetStage active && active.Matches(request, sourceNodeRid))
                return active.AbortState == TargetStageAbortState.Staged;
            if (existing is TargetStageTombstone terminal)
            {
                var matches = terminal.Matches(request, sourceNodeRid, requireCompleted: false);
                if (terminal.Outcome == TargetStageTerminalOutcome.Completed || matches)
                    return terminal.Outcome == TargetStageTerminalOutcome.Completed && matches;
            }
        }
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var (envelope, sourceRecoveries) = await BindCanonicalAuthorityInventoryAsync(
                store,
                transferredEnvelope,
                request,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            envelope.AggregateId != request.AggregateId
            || envelope.AggregateGeneration != request.AggregateGeneration
        )
            throw new InvalidDataException(
                "SPOT relocation aggregate fence does not match its root."
            );
        if (!ValidateActorDescriptors(envelope, request))
            return false;

        ZLinkAuthoritySnapshot? source;
        if (existing is TargetStage previous)
        {
            await previous.PublishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (
                    previous.TargetAttemptGeneration == request.TargetAttemptGeneration
                    || Volatile.Read(ref previous.AuthorityPublished) != 0
                    || !_staged.TryGetValue(fence, out var current)
                    || !ReferenceEquals(current, previous)
                )
                    return false;
                source = await ReadRestoreSourceAsync(store, request, envelope, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    source?.Relocation?.Phase != Pb.RelocationPhase.Prepared
                    || !await AbortLocalTargetStageAsync(fence, previous).ConfigureAwait(false)
                )
                    return false;
                if (
                    !_staged.TryGetValue(fence, out existing)
                    || existing
                        is not TargetStageTombstone { Outcome: TargetStageTerminalOutcome.Aborted }
                )
                    return false;
            }
            finally
            {
                previous.PublishGate.Release();
            }
        }
        else
        {
            source = await ReadRestoreSourceAsync(store, request, envelope, cancellationToken)
                .ConfigureAwait(false);
            if (source is null)
                return false;
            if (existing is not null && source.Relocation?.Phase != Pb.RelocationPhase.Prepared)
                return false;
        }
        var stage = await runtime
            .StageInboundSpotAggregateAsync(request, envelope, cancellationToken)
            .ConfigureAwait(false);
        stage = stage with { SourceRecoveries = sourceRecoveries };
        var tracked = false;
        try
        {
            if (
                source.Relocation
                    is { Phase: Pb.RelocationPhase.Prepared, Target: { } attempt } relocation
                && attempt.AttemptGeneration != request.TargetAttemptGeneration
            )
            {
                if (
                    !await store
                        .ReplacePreparedAggregateAttemptAsync(
                            fence,
                            stage.SpotParticipant.AuthorityKey,
                            source.StoreVersion,
                            relocation with
                            {
                                Target = attempt with
                                {
                                    AttemptGeneration = request.TargetAttemptGeneration,
                                },
                            },
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return false;
            }

            tracked = existing is null
                ? TryTrackStage(fence, stage)
                : _staged.TryUpdate(fence, stage, existing);
            if (!tracked)
                return _staged.TryGetValue(fence, out var winner)
                    && winner is TargetStage winningStage
                    && winningStage.Matches(request, sourceNodeRid);
            claim?.Attach(
                stage.Terminal.Task,
                () => ObservePreviousAsync(fence, stage),
                () =>
                    Volatile.Read(ref stage.Published) == 0
                    && ReferenceEquals(_staged.GetValueOrDefault(fence), stage)
            );
            ScheduleReconciliation();
            return true;
        }
        finally
        {
            if (!tracked)
                await AbortTargetStageAsync(stage).ConfigureAwait(false);
        }
    }

    internal static async ValueTask<(
        ZLinkRelocationEnvelope Envelope,
        IReadOnlyDictionary<ZLinkAuthorityKey, ReadOnlyMemory<byte>> SourceRecoveries
    )> BindCanonicalAuthorityInventoryAsync(
        IZLinkLocationRepository authorityStore,
        ZLinkRelocationEnvelope envelope,
        ZLinkCanonicalSpotStageContext request,
        CancellationToken cancellationToken
    )
    {
        if (!envelope.IsCanonicalStream)
            return (
                envelope,
                envelope.Participants.ToDictionary(
                    static state => state.AuthorityKey,
                    static state => state.RecoveryPayload
                )
            );
        var orderedStates = envelope
            .Participants.OrderBy(static participant => participant.CanonicalParticipantId)
            .ToArray();
        if (orderedStates.Length != request.Actors.Length + 1)
            throw new ZLinkRelocationDataLostException(
                "Canonical relocation state count does not match its authority inventory."
            );
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(request.SpotId);
        var actorsByKey = request.Actors.ToDictionary(static actor =>
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
        );
        var keys = actorsByKey
            .Keys.Append(spotKey)
            .OrderBy(static key => key.Value, StringComparer.Ordinal)
            .ToArray();
        var representative = await ReadAuthorityAsync(spotKey).ConfigureAwait(false);
        var capture =
            representative.Relocation
                is { Phase: Pb.RelocationPhase.Captured or Pb.RelocationPhase.Prepared } progress
            && progress.RelocationId == request.AggregateId
                ? progress
                : null;
        var inventory = capture is null
            ? null
            : await authorityStore
                .ReadAggregateInventoryAsync(
                    new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration),
                    capture.SourceInventorySha256,
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (inventory is not null && inventory.Count != keys.Length)
            throw new ZLinkRelocationDataLostException(
                "Canonical relocation state count does not match its sealed inventory."
            );

        var bound = new ZLinkRelocationParticipantEnvelope[orderedStates.Length];
        var sourceRecoveries = new Dictionary<ZLinkAuthorityKey, ReadOnlyMemory<byte>>();
        for (var index = 0; index < keys.Length; index++)
        {
            var key = keys[index];
            var snapshot =
                key == spotKey
                    ? representative
                    : await ReadAuthorityAsync(key).ConfigureAwait(false);
            var expectedVersion =
                key == spotKey && capture is not null
                    ? capture.Coordinator.ExpectedStoreVersion
                    : snapshot.StoreVersion;
            var sealedParticipant = inventory?[index];
            if (
                sealedParticipant is not null
                && (
                    sealedParticipant.Entry.AuthorityKey != key.Value
                    || sealedParticipant.Entry.ExpectedStoreVersion != expectedVersion
                )
            )
                throw new ZLinkRelocationDataLostException(
                    $"Authority '{key.Value}' differs from the sealed relocation inventory."
                );
            var state = orderedStates[index];
            var objectKind = snapshot.Allocation.ObjectKind;
            var stableType = key == spotKey ? request.StableType : actorsByKey[key].StableType;
            var authorityPayload =
                sealedParticipant?.Payload
                ?? (key == spotKey ? snapshot.Payload : actorsByKey[key].AuthorityPayload);
            bound[index] = state with
            {
                AuthorityKey = key,
                ObjectKind = objectKind,
                ObjectGeneration = snapshot.ObjectGeneration,
                AuthorityOwnerGeneration = snapshot.AuthorityOwnerGeneration,
            };
            sourceRecoveries.Add(
                key,
                ZLinkCanonicalParticipantRecoveryCodec.Encode(
                    new ZLinkCanonicalParticipantRecovery(
                        key,
                        objectKind,
                        snapshot.ObjectGeneration,
                        snapshot.AuthorityOwnerGeneration,
                        expectedVersion,
                        stableType,
                        authorityPayload,
                        sealedParticipant?.Mutation ?? ReadOnlyMemory<byte>.Empty
                    )
                )
            );
        }
        return (
            envelope with
            {
                AggregateGeneration = request.AggregateGeneration,
                Participants = bound,
                InventoryDigest = capture is null
                    ? envelope.InventoryDigest
                    : Convert.FromHexString(capture.SourceInventorySha256),
            },
            sourceRecoveries
        );

        async ValueTask<ZLinkAuthoritySnapshot> ReadAuthorityAsync(ZLinkAuthorityKey key)
        {
            var read = await authorityStore
                .ReadAuthorityAsync(key, cancellationToken)
                .ConfigureAwait(false);
            return read is ZLinkAuthorityReadResult.Found found
                ? found.Snapshot
                : throw new ZLinkRelocationDataLostException(
                    $"Canonical relocation authority '{key.Value}' is unavailable."
                );
        }
    }

    private static async ValueTask<ZLinkAuthoritySnapshot?> ReadRestoreSourceAsync(
        IZLinkLocationRepository authorityStore,
        ZLinkCanonicalSpotStageContext request,
        ZLinkRelocationEnvelope envelope,
        CancellationToken cancellationToken
    )
    {
        var spot = envelope.Participants.Single(static participant =>
            participant.ObjectKind
                is ZLinkPlacementObjectKind.UserSpot
                    or ZLinkPlacementObjectKind.InstanceSpot
        );
        var requestAggregateBytes = request.AggregateId.ToByteArray(bigEndian: true);
        var requestRelocationHigh = BinaryPrimitives.ReadUInt64BigEndian(
            requestAggregateBytes.AsSpan(0, 8)
        );
        var requestRelocationLow = BinaryPrimitives.ReadUInt64BigEndian(
            requestAggregateBytes.AsSpan(8, 8)
        );
        var coordinator = new ZLinkAuthorityRelocation.Fence(
            request.SourceNodeRid,
            request.SourceNodeLifecycleGeneration,
            request.SourceOwnerId,
            request.SourceOwnerLeaseGeneration
        );
        ZLinkAuthoritySnapshot? spotSnapshot = null;
        foreach (var participant in envelope.Participants)
        {
            var read = await authorityStore
                .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
                .ConfigureAwait(false);
            if (
                read is not ZLinkAuthorityReadResult.Found found
                || found.Snapshot.ObjectGeneration != participant.ObjectGeneration
                || found.Snapshot.AuthorityOwnerGeneration != participant.AuthorityOwnerGeneration
                || found.Snapshot.OwnerId != request.SourceOwnerId
                || found.Snapshot.OwnerLeaseGeneration <= 0
                || checked((ulong)found.Snapshot.OwnerLeaseGeneration)
                    != request.SourceOwnerLeaseGeneration
            )
                return null;

            if (found.Snapshot.Relocation is { } relocation)
            {
                if (
                    !relocation.HoldsRestoreSource(
                        request.AggregateId,
                        found.Snapshot,
                        coordinator,
                        request.CoordinatorExpectedAuthorityStoreVersion
                    )
                    || participant.AuthorityKey == spot.AuthorityKey
                        && !relocation.AcceptsAttempt(
                            new(
                                request.TargetNodeRid,
                                request.TargetNodeLifecycleGeneration,
                                request.TargetOwnerId,
                                request.TargetOwnerLeaseGeneration,
                                request.TargetAttemptGeneration
                            )
                        )
                )
                    return null;
            }
            // A durable relocation state for the same RelocationId that
            // already names a different target fences this staging request:
            // the contract has no different-target transition, so a second
            // target for the same relocation is always illegitimate.
            else if (
                ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                    found.Snapshot.Payload.Span,
                    out var recordedRelocation
                )
                && recordedRelocation.RelocationHigh == requestRelocationHigh
                && recordedRelocation.RelocationLow == requestRelocationLow
                && !string.IsNullOrEmpty(recordedRelocation.State.TargetNodeRid)
                && !StringComparer.Ordinal.Equals(
                    recordedRelocation.State.TargetNodeRid,
                    request.TargetNodeRid
                )
            )
                return null;

            if (participant.ObjectKind == ZLinkPlacementObjectKind.Actor)
            {
                if (
                    !ZLinkActorAuthorityPayloadCodec.TryDecode(
                        found.Snapshot.Payload.Span,
                        out var actor
                    )
                    || actor.MeshName != request.MeshName
                    || actor.NodeRid.ToHex() != request.SourceNodeRid
                    || actor.NodeGeneration != request.SourceNodeLifecycleGeneration
                )
                    return null;
            }
            else
            {
                if (
                    found.Snapshot.Relocation is null
                    && request.TargetAttemptGeneration != ZLinkAuthorityRelocation.FirstAttempt
                )
                    return null;
                spotSnapshot = found.Snapshot;
            }
        }
        if (spotSnapshot is null)
            return null;
        if (request.InstanceSpot)
            return
                ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                    spotSnapshot.Payload.Span,
                    out var instance
                )
                && instance.SpotId == request.SpotId
                && instance.StableType == request.StableType
                && instance.MeshName == request.MeshName
                && instance.NodeRid.ToHex() == request.SourceNodeRid
                && instance.NodeGeneration == request.SourceNodeLifecycleGeneration
                ? spotSnapshot
                : null;
        return
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(spotSnapshot.Payload.Span, out var user)
            && user.SpotId == request.SpotId
            && user.StableType == request.StableType
            && user.MeshName == request.MeshName
            && user.NodeRid.ToHex() == request.SourceNodeRid
            && user.NodeGeneration == request.SourceNodeLifecycleGeneration
            ? spotSnapshot
            : null;
    }

    private static bool ValidateActorDescriptors(
        ZLinkRelocationEnvelope envelope,
        ZLinkCanonicalSpotStageContext request
    )
    {
        var participants = envelope
            .Participants.Where(static participant =>
                participant.ObjectKind == ZLinkPlacementObjectKind.Actor
            )
            .ToDictionary(
                static participant => participant.AuthorityKey,
                static participant => participant
            );
        if (participants.Count != request.Actors.Length)
            return false;
        var actorIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var descriptor in request.Actors)
        {
            if (
                !actorIds.Add(descriptor.ActorId)
                || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    descriptor.AuthorityPayload,
                    out var actor
                )
                || actor.ActorId != descriptor.ActorId
                || actor.StableType != descriptor.StableType
                || !participants.ContainsKey(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(descriptor.ActorId)
                )
            )
                return false;
        }
        return true;
    }

    internal async ValueTask<bool> PublishInboundAsync(
        ZLinkAggregateFence fence,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        await CleanupExpiredAsync().ConfigureAwait(false);
        if (!_staged.TryGetValue(fence, out var entry))
            return false;
        if (entry is TargetStageTombstone terminal)
            return terminal.SourceNodeRid == sourceNodeRid
                && terminal.Outcome == TargetStageTerminalOutcome.Completed;
        if (entry is not TargetStage stage || stage.SourceNodeRid != sourceNodeRid)
            return false;
        return await ReconcileStageAuthorityAsync(stage, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask FinalizeStageCoreAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        await runtime
            .PublishInboundSpotAggregateCoreAsync(stage, cancellationToken)
            .ConfigureAwait(false);
        if (!stage.Envelope.IsCanonicalStream)
        {
            await NormalizeAuthorityAsync(stage, markersOnly: true).ConfigureAwait(false);
            return;
        }
        // Admission opens from the publish path once queue merge, the one-way
        // session route update, and lifecycle callbacks complete: replay orders
        // the staged journal and held ingress, then the
        // trailing-reserve-then-open primitive orders followed frames before
        // direct ingress. Only the first marker attempt precedes admission.
        await runtime
            .OpenInboundSpotAggregateAdmissionAsync(
                stage,
                async () =>
                {
                    await RecordTargetPhaseAsync(
                            stage,
                            Pb.RelocationPhase.Activated,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    await NormalizeAuthorityAsync(stage, markersOnly: true).ConfigureAwait(false);
                }
            )
            .ConfigureAwait(false);
    }

    private async ValueTask RecordTargetPhaseAsync(
        TargetStage stage,
        Pb.RelocationPhase phase,
        CancellationToken cancellationToken
    )
    {
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var spot = stage.SpotParticipant;
        var read = await store
            .ReadAuthorityAsync(spot.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.AuthorityOwnerGeneration != stage.TargetAuthorityOwnerGeneration
            || !MatchesStageAuthority(
                stage,
                spot,
                found.Snapshot,
                stage.TargetOwner,
                Convert.ToHexString(stage.Envelope.InventoryDigest.Span).ToLowerInvariant()
            )
        )
            throw new ZLinkRelocationDataLostException(
                "SPOT authority changed before target dispatch opened."
            );

        await WriteTargetPhaseAsync(store, stage, found.Snapshot, phase, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkAuthoritySnapshot?> WriteTargetPhaseAsync(
        IZLinkLocationRepository store,
        TargetStage stage,
        ZLinkAuthoritySnapshot snapshot,
        Pb.RelocationPhase phase,
        CancellationToken cancellationToken
    )
    {
        var relocation = snapshot.Relocation!;
        if (relocation.Phase >= phase)
            return snapshot;

        var result = await store
            .CompareExchangeAuthorityAsync(
                stage.SpotParticipant.AuthorityKey,
                snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    snapshot.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    TargetOwner: null,
                    TargetAllocation: null
                )
                {
                    Relocation = relocation with { Phase = phase },
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        // A committed participant fence can still reject the phase write. Dispatch
        // uses the confirmed publication and the poller completes the phase after unfencing.
        if (
            phase == Pb.RelocationPhase.Activated
            && result
                is ZLinkAuthorityCompareExchangeResult.Conflict
                {
                    MembershipFailure: ZLinkFrameworkErrorKind.Unavailable,
                    Current: ZLinkAuthorityReadResult.Found { Snapshot: var current },
                }
            && OwnsProgress(snapshot, current, stage.Envelope.AggregateId)
        )
            return snapshot;
        if (
            phase == Pb.RelocationPhase.Completed
            && result is ZLinkAuthorityCompareExchangeResult.Conflict conflict
            && ProgressGone(conflict.Current, snapshot, stage.Envelope.AggregateId)
        )
            return null;
        if (result is not ZLinkAuthorityCompareExchangeResult.Stored stored)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"SPOT '{stage.Spot.Activation.SpotId}' dispatch phase update conflicted.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        await runtime
            .RecordAuthorityWriteAsync(stage.SpotParticipant.AuthorityKey, stored.Snapshot)
            .ConfigureAwait(false);
        return stored.Snapshot;
    }

    private async ValueTask<Dictionary<
        ZLinkAuthorityKey,
        ZLinkAuthoritySnapshot
    >?> ReadStagedAuthoritiesAsync(TargetStage stage, CancellationToken cancellationToken)
    {
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var targetOwner = stage.TargetOwner;
        var inventory = Convert.ToHexString(stage.Envelope.InventoryDigest.Span).ToLowerInvariant();
        var spot = stage.SpotParticipant;
        var spotRead = await authorityStore
            .ReadAuthorityAsync(spot.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            spotRead is not ZLinkAuthorityReadResult.Found publishedSpot
            || !MatchesStageAuthority(stage, spot, publishedSpot.Snapshot, targetOwner, inventory)
        )
            return null;

        var reads = await Task.WhenAll(
                stage
                    .Envelope.Participants.Where(participant =>
                        participant.AuthorityKey != spot.AuthorityKey
                    )
                    .Select(async participant =>
                        (
                            Participant: participant,
                            Read: await authorityStore
                                .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
                                .ConfigureAwait(false)
                        )
                    )
            )
            .ConfigureAwait(false);
        var authorities = new Dictionary<ZLinkAuthorityKey, ZLinkAuthoritySnapshot>(
            reads.Length + 1
        )
        {
            [spot.AuthorityKey] = publishedSpot.Snapshot,
        };
        foreach (var (participant, read) in reads)
        {
            if (
                read is not ZLinkAuthorityReadResult.Found current
                || !MatchesStageAuthority(
                    stage,
                    participant,
                    current.Snapshot,
                    targetOwner,
                    inventory
                )
            )
                return null;
            authorities.Add(participant.AuthorityKey, current.Snapshot);
        }
        return authorities;
    }

    internal TargetStage? FindActorAdmissionStage(
        ZLinkActorRuntimeState actor,
        ActorMessageFollowIngress ingress
    )
    {
        if (
            actor.NativeActorRef is not { } target
            || target.Generation != ingress.TargetActor.ObjectGeneration
            || target.NodeRid != ingress.TargetActor.NodeRid
        )
            return null;

        foreach (var entry in _staged)
        {
            if (
                entry.Value is TargetStage stage
                && stage.Node.Node.RoutingId == target.NodeRid
                && stage.TargetNodeLifecycleGeneration == ingress.TargetNodeGeneration
                && stage.TargetOwnerLeaseGeneration == ingress.OwnerLeaseGeneration
                && stage.ActorTargetAuthorityOwnerGenerations.ContainsKey(actor.RuntimeActorId)
                && actor.Handoff.IsKnown(entry.Key.AggregateId.ToString("N"))
            )
                return stage;
        }
        return null;
    }

    internal Func<Task<bool>>? ConfirmSpotIngress(
        RoutingId nodeRid,
        SpotRelocationIngress request,
        CancellationToken cancellationToken
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(request.SpotId);
        foreach (var candidate in _staged.Values)
        {
            if (
                candidate is TargetStage stage
                && stage.SpotParticipant.ObjectKind == request.ObjectKind
                && stage.SpotParticipant.AuthorityKey == key
                && stage.SpotParticipant.ObjectGeneration == request.SpotGeneration
                && stage.Node.Node.RoutingId == nodeRid
                && stage.TargetNodeLifecycleGeneration == request.NodeGeneration
                && stage.TargetOwnerLeaseGeneration == request.OwnerLeaseGeneration
                && Volatile.Read(ref stage.AdmissionOpened) == 0
            )
            {
                return request.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                    ? ConfirmInstanceSpotAsync
                    : ConfirmAuthorityAsync;

                async Task<bool> ConfirmAuthorityAsync()
                {
                    request.ConfirmedOrigin = await ReadAdmissionOriginAsync(
                            stage,
                            key,
                            request.AuthorityOwnerGeneration,
                            request.SourceNodeRid,
                            request.SourceNodeGeneration,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    return request.ConfirmedOrigin is not null;
                }

                async Task<bool> ConfirmInstanceSpotAsync()
                {
                    if (!await ConfirmAuthorityAsync().ConfigureAwait(false))
                        return false;

                    // Connect ingress to the sealed execution queue before catalog publication.
                    stage.Spot.Activation.AttachNativeDispatch();
                    return true;
                }
            }
        }
        return null;
    }

    internal async Task<ZLinkRelocationOrigin?> ReadAdmissionOriginAsync(
        TargetStage stage,
        ZLinkAuthorityKey key,
        ulong authorityOwnerGeneration,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        if (stage.AbortState != TargetStageAbortState.Staged)
            return null;
        var participant = stage.Envelope.Participants.Single(item => item.AuthorityKey == key);
        var store =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var owner = stage.TargetOwner;
        var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        return
            read is ZLinkAuthorityReadResult.Found found
            && MatchesStageAuthority(
                stage,
                participant,
                found.Snapshot,
                owner,
                Convert.ToHexString(stage.Envelope.InventoryDigest.Span).ToLowerInvariant()
            )
            && runtime.LocationLifecycle?.IsOwnerLeaseValid(owner) == true
            && stage.AbortState == TargetStageAbortState.Staged
            && stage.OriginFor(participant, found.Snapshot.AuthorityOwnerGeneration) is { } origin
            && origin.Accepts(sourceNodeRid, sourceNodeGeneration, authorityOwnerGeneration)
            ? origin
            : null;
    }

    private static bool MatchesStageAuthority(
        TargetStage stage,
        ZLinkRelocationParticipantEnvelope participant,
        ZLinkAuthoritySnapshot authority,
        ZLinkLocationOwnerToken targetOwner,
        string inventory
    ) =>
        ZLinkAuthorityRelocation.MatchesCommittedTarget(
            authority,
            stage.Envelope.AggregateId,
            participant.AuthorityKey == stage.SpotParticipant.AuthorityKey
                ? stage.TargetAttemptGeneration
                : null
        )
        && authority.Allocation.ObjectKind == participant.ObjectKind
        && authority.ObjectGeneration == participant.ObjectGeneration
        && authority.AuthorityOwnerGeneration > participant.AuthorityOwnerGeneration
        && authority.Allocation.Descriptor
            == new ZLinkMeshNodeDescriptorKey(stage.TargetMeshName, stage.Node.Node.RoutingId)
        && authority.Allocation.DescriptorLifecycleGeneration == stage.TargetNodeLifecycleGeneration
        && authority.OwnerId == targetOwner.OwnerId
        && authority.OwnerLeaseGeneration == targetOwner.LeaseGeneration
        && authority.Relocation!.SourceInventorySha256 == inventory;

    private ValueTask<bool> AbortLocalTargetStageAsync(
        ZLinkAggregateFence fence,
        TargetStage stage
    ) =>
        stage.RunAbortCleanupAsync(async () =>
        {
            // Local disposal neither changes Store authority nor resumes the source.
            await AbortTargetStageAsync(stage).ConfigureAwait(false);
            return TryCompleteStage(fence, stage, TargetStageTerminalOutcome.Aborted);
        });

    private async ValueTask AbortTargetStageAsync(TargetStage stage)
    {
        await runtime.AbortInboundSpotAggregateAsync(stage).ConfigureAwait(false);
    }

    internal async ValueTask<bool> AbortInboundAsync(
        ZLinkAggregateFence fence,
        RoutingId sourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        await CleanupExpiredAsync().ConfigureAwait(false);
        if (!_staged.TryGetValue(fence, out var candidate))
            return true;
        if (candidate is TargetStageTombstone terminal)
            return terminal.SourceNodeRid == sourceNodeRid
                && terminal.Outcome == TargetStageTerminalOutcome.Aborted;
        if (candidate is not TargetStage stage || stage.SourceNodeRid != sourceNodeRid)
            return false;

        if (stage.AbortState == TargetStageAbortState.Aborted)
            return true;
        if (
            Volatile.Read(ref stage.AuthorityPublished) != 0
            || Volatile.Read(ref stage.Published) != 0
        )
            return false;
        return await DiscardUnpublishedStageAsync(fence, stage).ConfigureAwait(false);
    }

    private async ValueTask<bool> NormalizeAuthorityAsync(
        TargetStage stage,
        bool markersOnly = false
    )
    {
        var cancellationToken = stage.NormalizationStop.Token;
        var authorityStore =
            registration.Locations.ResolveStore()
            ?? throw new ZLinkConfigurationException("Location Store is not registered.");
        var locations = runtime.LocationLifecycle;
        if (locations is null)
        {
            stage.Terminal.TrySetCanceled();
            return false;
        }
        var owner = stage.TargetOwner;
        bool Active() =>
            !stage.NormalizationStop.IsCancellationRequested
            && !runtime.ShutdownToken.IsCancellationRequested
            && !runtime.DrainAdmission.IsShuttingDown
            && locations.IsOwnerLeaseValid(owner);

        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        if (markersOnly)
        {
            using var deadline = new CancellationTokenSource(
                registration.Locations.Options.OwnerLeaseRenewTimeout,
                registration.TimeProvider
            );
            using var attempt = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                deadline.Token
            );
            cancellationToken = attempt.Token;
            await RetryPendingAsync(
                    stage,
                    Active,
                    NormalizeParticipantAsync,
                    cancellationToken,
                    ScheduleReconciliation,
                    deadline.Token
                )
                .ConfigureAwait(false);
            return false;
        }

        await NormalizeAndSignalTerminalAsync(
                stage,
                () =>
                    RetryPendingAsync(
                        stage,
                        Active,
                        NormalizeParticipantAsync,
                        cancellationToken,
                        ScheduleReconciliation
                    )
            )
            .ConfigureAwait(false);
        return stage.Terminal.Task.IsCompletedSuccessfully;

        async ValueTask<bool> NormalizeParticipantAsync(ZLinkAuthorityKey key)
        {
            var published = stage.GetPublishedAuthority(key);
            var result = await authorityStore
                .NormalizeParticipantAsync(
                    key,
                    fence,
                    published,
                    () => !cancellationToken.IsCancellationRequested && Active(),
                    cancellationToken,
                    markersOnly
                )
                .ConfigureAwait(false);
            if (markersOnly || !result.Ready)
                return result.Ready;
            var authority = result.Row;
            if (authority is null || !OwnsProgress(published, authority, fence.AggregateId))
                return true;
            if (!Active())
                return false;
            if (key == stage.SpotParticipant.AuthorityKey && stage.Envelope.IsCanonicalStream)
            {
                var completed = await WriteTargetPhaseAsync(
                        authorityStore,
                        stage,
                        authority,
                        Pb.RelocationPhase.Completed,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (completed is null)
                    return true;
                authority = completed;
            }
            if (!Active())
                return false;
            var removal = await locations
                .CompareExchangeAuthorityAsync(
                    authorityStore,
                    key,
                    authority.StoreVersion,
                    ProgressRemoval(published, authority),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (removal is ZLinkAuthorityCompareExchangeResult.Conflict conflict)
                return ProgressGone(conflict.Current, published, fence.AggregateId);
            return removal is ZLinkAuthorityCompareExchangeResult.Stored;
        }
    }

    private const int MaxConcurrentCleanup = 64;

    internal static async ValueTask RetryPendingAsync(
        TargetStage stage,
        Func<bool> active,
        Func<ZLinkAuthorityKey, ValueTask<bool>> normalize,
        CancellationToken cancellationToken,
        Action? wake = null,
        CancellationToken deadline = default
    )
    {
        if (stage.Terminal.Task.IsCompleted)
            return;
        var markersOnly = deadline.CanBeCanceled;
        var pending = stage.PendingNormalization ??= PendingParticipants(stage);
        var writes = stage.InFlight;
        // The publish gate owns both collections. A late marker still occupies its slot.
        await CollectAsync().ConfigureAwait(false);
        // Slot wakes continue this pass. Failed rows go to the back for the next poll.
        if (stage.RemainingInPass == 0)
            stage.RemainingInPass = pending.Count;
        while (stage.RemainingInPass > 0 || (markersOnly && writes.Count > 0))
        {
            if (!active())
            {
                stage.Terminal.TrySetCanceled();
                return;
            }
            if (cancellationToken.IsCancellationRequested)
                break;
            if (writes.Count == MaxConcurrentCleanup || stage.RemainingInPass == 0)
            {
                if (!markersOnly)
                    break;
                try
                {
                    await Task.WhenAny(writes.Values)
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                await CollectAsync().ConfigureAwait(false);
                continue;
            }

            var key = pending.Dequeue();
            Interlocked.Decrement(ref stage.RemainingInPass);
            var write = TryNormalizeAsync(key);
            if (write.IsCompleted)
            {
                if (!await write.ConfigureAwait(false))
                    pending.Enqueue(key);
                continue;
            }
            writes.Add(key, write);
            if (wake is not null)
            {
                _ = write.ContinueWith(
                    completed =>
                    {
                        // Even a failed write frees a slot for an unstarted participant.
                        if (markersOnly)
                        {
                            if (!deadline.IsCancellationRequested)
                                return;
                        }
                        else if (
                            completed.IsCompletedSuccessfully
                            && !completed.Result
                            && Volatile.Read(ref stage.RemainingInPass) == 0
                        )
                            return;
                        if (!stage.Terminal.Task.IsCompleted)
                            wake();
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            }
        }
        if (deadline.IsCancellationRequested)
            stage.WarnIncomplete(active);

        async ValueTask CollectAsync()
        {
            foreach (var (key, write) in writes.ToArray())
            {
                if (!write.IsCompleted)
                    continue;
                writes.Remove(key);
                if (!await write.ConfigureAwait(false))
                    pending.Enqueue(key);
            }
        }

        async Task<bool> TryNormalizeAsync(ZLinkAuthorityKey key)
        {
            try
            {
                if (await normalize(key).ConfigureAwait(false))
                    return !markersOnly;
            }
            catch (Exception error) when (error is not ZLinkAuthorityGenerationExhaustedException)
            {
                // Unreadable rows and uncertain writes stay pending for the next poll.
            }
            if (!cancellationToken.IsCancellationRequested)
                stage.WarnIncomplete(active);
            return false;
        }
    }

    internal static ZLinkAuthorityMutation.Put ProgressRemoval(
        ZLinkAuthoritySnapshot published,
        ZLinkAuthoritySnapshot authority
    ) =>
        new(
            authority.Payload.Span.SequenceEqual(published.Payload.Span)
            && ZLinkRelocationAuthorityPayloadCodec.TryDecode(authority.Payload.Span, out _)
                ? BuildSteadyAuthorityPayload(authority.Allocation.ObjectKind, authority.Payload)
                : authority.Payload,
            ZLinkAuthorityGenerationTransition.Preserve,
            TargetOwner: null,
            TargetAllocation: null
        )
        {
            ClearRelocation = true,
            Relocation = authority.Relocation,
        };

    private static bool ProgressGone(
        ZLinkAuthorityReadResult current,
        ZLinkAuthoritySnapshot published,
        Guid relocationId
    ) =>
        current is ZLinkAuthorityReadResult.Missing
        || current is ZLinkAuthorityReadResult.Found found
            && !OwnsProgress(published, found.Snapshot, relocationId);

    internal static bool OwnsProgress(
        ZLinkAuthoritySnapshot published,
        ZLinkAuthoritySnapshot current,
        Guid relocationId
    ) =>
        published.HasSameOwnership(current)
        && published.OwnerLeaseGeneration == current.OwnerLeaseGeneration
        && current.Relocation?.RelocationId == relocationId;

    internal static async ValueTask NormalizeAndSignalTerminalAsync(
        TargetStage stage,
        Func<ValueTask> normalizeAuthority
    )
    {
        await normalizeAuthority().ConfigureAwait(false);
        if (stage.PendingNormalization is { Count: > 0 } || stage.InFlight.Count > 0)
            return;
        // Wake the next Join when Store normalization is confirmed.
        stage.Terminal.TrySetResult();
    }

    internal static ReadOnlyMemory<byte> BuildSteadyAuthorityPayload(
        ZLinkPlacementObjectKind kind,
        ReadOnlyMemory<byte> payload
    )
    {
        if (
            kind == ZLinkPlacementObjectKind.UserSpot
            && ZLinkUserSpotAuthorityPayloadCodec.TryDecode(payload.Span, out var user)
        )
            return ZLinkUserSpotAuthorityPayloadCodec.Encode(
                user with
                {
                    State = ZLinkUserSpotAuthorityState.Ready,
                }
            );
        if (
            kind == ZLinkPlacementObjectKind.InstanceSpot
            && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(payload.Span, out var instance)
        )
            return ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                instance with
                {
                    State = ZLinkInstanceSpotAuthorityState.Ready,
                }
            );
        if (
            kind == ZLinkPlacementObjectKind.Actor
            && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(payload.Span, out var actor)
        )
            return ZLinkActorAuthorityPayloadCodec.Encode(
                actor with
                {
                    State = ZLinkActorAuthorityState.Ready,
                }
            );
        throw new ZLinkRelocationDataLostException(
            $"Relocation participant kind '{kind}' has an invalid authority payload."
        );
    }

    internal void ScheduleReconciliation()
    {
        // The loop replaces this wake after each wait, so a schedule during a
        // pass completes the next wait instead of waiting a polling interval.
        Volatile.Read(ref _reconciliationWake).TrySetResult();
        if (Interlocked.CompareExchange(ref _reconciliationRunning, 1, 0) != 0)
            return;
        if (
            !runtime.TryRunDetached("spot-retire-target-reconciliation", RunReconciliationLoopAsync)
        )
        {
            StopPendingNormalizations();
            Interlocked.Exchange(ref _reconciliationRunning, 0);
        }
    }

    private void StopPendingNormalizations()
    {
        foreach (var stage in _staged.Values.OfType<TargetStage>())
            if (stage.PendingNormalization is not null)
                StopNormalization(stage);
    }

    private bool ShouldStopNormalization(TargetStage stage) =>
        stage.Terminal.Task.IsCanceled
        || runtime.DrainAdmission.IsShuttingDown
        || runtime.ShutdownToken.IsCancellationRequested
        || !IsStageOwnerLeaseValid(stage);

    private void StopNormalization(TargetStage stage)
    {
        if (stage.Terminal.TrySetCanceled() || stage.Terminal.Task.IsCanceled)
        {
            stage.NormalizationStop.Cancel();
            CompleteActorReplay(
                stage,
                runtime.DrainAdmission.IsShuttingDown
                || runtime.ShutdownToken.IsCancellationRequested
                    ? ZLinkFrameworkErrorKind.ShuttingDown
                    : ZLinkFrameworkErrorKind.Unavailable
            );
        }
        _staged.TryRemove(
            new KeyValuePair<ZLinkAggregateFence, ITargetStageEntry>(
                new(stage.Envelope.AggregateId, stage.Envelope.AggregateGeneration),
                stage
            )
        );
    }

    private async ValueTask RunReconciliationLoopAsync(CancellationToken cancellationToken)
    {
        var locations = services.GetService<ZLinkLocationRuntime>();
        void OnOwnerTermChanged()
        {
            foreach (var stage in ActiveStages)
                if (stage.PendingNormalization is not null && ShouldStopNormalization(stage))
                    StopNormalization(stage);
            Volatile.Read(ref _reconciliationWake).TrySetResult();
        }

        runtime.DrainAdmission.ShutdownDraining += StopPendingNormalizations;
        if (locations is not null)
            locations.OwnerTermChanged += OnOwnerTermChanged;
        using var shutdown = runtime.DrainAdmission.ShutdownStartedToken.Register(
            StopPendingNormalizations
        );
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await CleanupExpiredAsync().ConfigureAwait(false);
                foreach (var stage in _staged.Values.OfType<TargetStage>().ToArray())
                {
                    try
                    {
                        await ReconcileStageAuthorityAsync(stage, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                        when (cancellationToken.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception exception)
                    {
                        runtime.ErrorSink.ReportRuntimeTaskException(
                            $"spot-retire-target-reconciliation:{stage.Envelope.AggregateId:N}",
                            exception
                        );
                        if (exception is ZLinkAuthorityGenerationExhaustedException)
                        {
                            services
                                .GetService<IZLinkRuntimeTerminalFailureSink>()
                                ?.SealError(exception);
                            return;
                        }
                    }
                }

                await Task.WhenAny(
                        Task.Delay(
                            registration.Locations.Options.PollingInterval,
                            registration.TimeProvider,
                            cancellationToken
                        ),
                        Volatile.Read(ref _reconciliationWake).Task
                    )
                    .ConfigureAwait(false);
                Interlocked.Exchange(ref _reconciliationWake, NewReconciliationWake());
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        finally
        {
            runtime.DrainAdmission.ShutdownDraining -= StopPendingNormalizations;
            if (locations is not null)
                locations.OwnerTermChanged -= OnOwnerTermChanged;
            if (cancellationToken.IsCancellationRequested)
                StopPendingNormalizations();
            Interlocked.Exchange(ref _reconciliationRunning, 0);
        }
    }

    private static TaskCompletionSource NewReconciliationWake() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async ValueTask<bool> ReconcileStageAuthorityAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        await stage.PublishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (stage.AbortState != TargetStageAbortState.Staged)
                return false;
            var forceStopToken = runtime.ForceStopToken;
            using var forceStop = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                forceStopToken
            );
            cancellationToken = forceStop.Token;
            if (stage.PendingNormalization is not null)
            {
                if (ShouldStopNormalization(stage))
                {
                    StopNormalization(stage);
                    return true;
                }
                if (stage.Terminal.Task.IsCompletedSuccessfully)
                {
                    runtime.ScheduleRelocationSessionRouteConvergence(stage);
                    CompleteStage(stage, TargetStageTerminalOutcome.Completed);
                }
                else if (await NormalizeAuthorityAsync(stage).ConfigureAwait(false))
                    FinishPublication(stage);
                else if (stage.Terminal.Task.IsCanceled)
                    StopNormalization(stage);
                return true;
            }
            if (!await ConfirmStageAuthorityAsync(stage, cancellationToken).ConfigureAwait(false))
                return false;
            return await CompleteInboundThenNormalizeCoreAsync(stage, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            stage.PublishGate.Release();
        }
    }

    private async ValueTask<bool> ConfirmStageAuthorityAsync(
        TargetStage stage,
        CancellationToken cancellationToken
    )
    {
        if (Volatile.Read(ref stage.AuthorityPublished) != 0)
            return true;
        cancellationToken.ThrowIfCancellationRequested();
        var authorities = await ReadStagedAuthoritiesAsync(stage, cancellationToken)
            .ConfigureAwait(false);
        if (authorities is null)
            return false;
        stage.RememberAuthorityPublication(authorities);
        Volatile.Write(ref stage.AuthorityPublished, 1);
        return true;
    }

    private async ValueTask CleanupExpiredAsync()
    {
        var now = Stopwatch.GetElapsedTime(0);
        RemoveExpiredTombstones(now);
        await CleanupExpiredStagesAsync(now).ConfigureAwait(false);
    }

    internal void RemoveExpiredTombstones(TimeSpan now)
    {
        while (
            _terminalOrder.TryPeek(out var terminalFence)
            && (
                !_staged.TryGetValue(terminalFence, out var terminalEntry)
                || terminalEntry is TargetStageTombstone tombstone && tombstone.ExpiresAt <= now
            )
        )
        {
            _terminalOrder.TryDequeue(out _);
            if (terminalEntry is TargetStageTombstone)
                _staged.TryRemove(
                    new KeyValuePair<ZLinkAggregateFence, ITargetStageEntry>(
                        terminalFence,
                        terminalEntry
                    )
                );
        }
    }

    private async ValueTask CleanupExpiredStagesAsync(TimeSpan now)
    {
        foreach (
            var entry in _staged
                .Where(entry => entry.Value is TargetStage stage && IsCleanupCandidate(stage, now))
                .ToArray()
        )
        {
            var stage = (TargetStage)entry.Value;
            if (
                !_staged.TryGetValue(entry.Key, out var current) || !ReferenceEquals(current, stage)
            )
                continue;
            _ = await RunStageAbortCleanupAsync(
                    entry.Key,
                    stage,
                    () =>
                        TryCompleteStage(
                            entry.Key,
                            stage,
                            Volatile.Read(ref stage.Published) == 0
                                ? TargetStageTerminalOutcome.Aborted
                                : TargetStageTerminalOutcome.Completed
                        )
                )
                .ConfigureAwait(false);
        }
    }

    internal static async ValueTask<bool> TryCleanupExpiredStageAsync(
        TargetStage stage,
        Func<CancellationToken, ValueTask<bool>> reconcileAuthority,
        Func<CancellationToken, ValueTask> releaseAggregate,
        Func<bool> remove,
        Func<ValueTask> abort,
        Func<CancellationToken> getForceStopToken
    )
    {
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentNullException.ThrowIfNull(reconcileAuthority);
        ArgumentNullException.ThrowIfNull(releaseAggregate);
        ArgumentNullException.ThrowIfNull(remove);
        ArgumentNullException.ThrowIfNull(abort);
        ArgumentNullException.ThrowIfNull(getForceStopToken);
        if (Volatile.Read(ref stage.Published) == 0)
        {
            var forceStopToken = getForceStopToken();
            try
            {
                // No commit of this stage can follow the release, so one read of the authority
                // rows decides whether the target owns them or the staging ends.
                await releaseAggregate(forceStopToken).ConfigureAwait(false);
                if (
                    await reconcileAuthority(forceStopToken).ConfigureAwait(false)
                    || Volatile.Read(ref stage.AuthorityPublished) != 0
                )
                    return false;
            }
            catch (OperationCanceledException) when (forceStopToken.IsCancellationRequested)
            {
                // Release the shared claim so shutdown can finish local cleanup.
                return false;
            }
        }
        if (Volatile.Read(ref stage.Published) == 0)
            await abort().ConfigureAwait(false);
        return remove();
    }

    //  Location runtime §10: an unpublished stage is never discarded because
    //  time passed; only its authority settlement discards it
    //  (DiscardUnpublishedStageAsync). Retention bounds only published stages.
    private static bool IsCleanupCandidate(TargetStage stage, TimeSpan now) =>
        stage.ExpiresAt <= now
        && stage.Terminal.Task.IsCompletedSuccessfully
        // Session route convergence runs detached after admission
        // opens; an expired but unconverged stage must survive so the
        // reconciliation poller can keep re-driving the route commit.
        && Volatile.Read(ref stage.SessionRoutesConverged) != 0;

    internal void CompleteStage(TargetStage stage, TargetStageTerminalOutcome outcome)
    {
        if (
            outcome == TargetStageTerminalOutcome.Completed
            && Volatile.Read(ref stage.Published) != 0
            && Volatile.Read(ref stage.SessionRoutesConverged) == 0
        )
            return;
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        _ = TryCompleteStage(fence, stage, outcome);
    }

    internal bool HasPendingNormalization =>
        ActiveStages.Any(stage =>
            stage.PendingNormalization is not null && !stage.Terminal.Task.IsCompleted
        );

    internal async ValueTask<bool> HasFinishingSpotTargetAsync(CancellationToken cancellationToken)
    {
        if (registration.Locations.ResolveStore() is not { } store)
            return false;

        // The Spot root and its members commit and normalize as one aggregate.
        // Recheck only local target stages because the Store can settle first.
        if (HasPendingNormalization)
            return true;
        var stages = ActiveStages.Where(stage => !stage.Terminal.Task.IsCompleted).ToArray();
        var stagesByRoot = stages.GroupBy(static stage => stage.SpotParticipant.AuthorityKey);
        foreach (var candidates in stagesByRoot)
        {
            var read = await store
                .ReadAuthorityAsync(candidates.Key, cancellationToken)
                .ConfigureAwait(false);
            if (
                read is ZLinkAuthorityReadResult.Found found
                && candidates.Any(stage =>
                    found.Snapshot.ObjectGeneration == stage.SpotParticipant.ObjectGeneration
                    && ZLinkAuthorityRelocation.MatchesCommittedTarget(
                        found.Snapshot,
                        stage.Envelope.AggregateId,
                        stage.TargetAttemptGeneration
                    )
                )
            )
            {
                return true;
            }
        }
        return false;
    }

    internal Task? FindPendingTargetTerminal(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot authority
    )
    {
        foreach (var stage in _staged.Values.OfType<TargetStage>())
        {
            if (
                stage.PendingNormalization is null
                || stage.Terminal.Task.IsCompletedSuccessfully
                || !stage.IncludesPublishedAuthority(key)
            )
                continue;
            var published = stage.GetPublishedAuthority(key);
            if (
                authority.Relocation is { } progress
                && progress.RelocationId != stage.Envelope.AggregateId
            )
                continue;
            if (
                published.HasSameOwnership(authority)
                && published.OwnerLeaseGeneration == authority.OwnerLeaseGeneration
            )
                return stage.Terminal.Task;
        }
        return null;
    }

    internal Task? FindTargetTerminal(
        ZLinkCanonicalRelocationAuthorityState previous,
        ZLinkAuthorityKey key
    )
    {
        var fence = ZLinkAggregateInventory.RelocationFence(
            DecodeRelocationId(
                new ZLinkServiceWireCodec.RelocationWireId(
                    previous.RelocationHigh,
                    previous.RelocationLow
                )
            )
        );
        if (
            FindWireStage(fence, previous.TargetAttemptGeneration) is not { } stage
            || !stage.Envelope.Participants.Any(value => value.AuthorityKey == key)
        )
            return null;
        return stage.Terminal.Task;
    }

    private bool TryCompleteStage(
        ZLinkAggregateFence fence,
        TargetStage stage,
        TargetStageTerminalOutcome outcome
    )
    {
        var tombstone = new TargetStageTombstone(
            stage.SourceNodeRid,
            stage.StageRequestDigest.ToArray(),
            outcome,
            Stopwatch.GetElapsedTime(0) + TombstoneRetention
        );
        if (!_staged.TryUpdate(fence, tombstone, stage))
            return false;
        if (outcome == TargetStageTerminalOutcome.Aborted)
            stage.Terminal.TrySetResult();
        else if (
            stage.Terminal.Task.IsCompletedSuccessfully
            && registration.Locations.ResolveStore() is { } provider
        )
            _ = runtime.TryRunDetached(
                $"relocation-inventory:{fence.AggregateId:N}",
                async token =>
                {
                    await Task.Yield();
                    await provider
                        .CleanupCommittedInventoryAsync(fence, token)
                        .ConfigureAwait(false);
                }
            );
        _terminalOrder.Enqueue(fence);
        return true;
    }
}

internal interface ITargetStageEntry
{
    TimeSpan ExpiresAt { get; }
}

internal enum TargetStageAbortState
{
    Staged = 0,
    Aborting = 1,
    Aborted = 2,
}

internal enum TargetStageTerminalOutcome
{
    Completed = 0,
    Aborted = 1,
}

internal sealed record TargetStageTombstone(
    RoutingId SourceNodeRid,
    byte[] StageRequestDigest,
    TargetStageTerminalOutcome Outcome,
    TimeSpan ExpiresAt
) : ITargetStageEntry
{
    internal bool Matches(
        ZLinkCanonicalSpotStageContext request,
        RoutingId sourceNodeRid,
        bool requireCompleted
    ) =>
        SourceNodeRid == sourceNodeRid
        && (!requireCompleted || Outcome == TargetStageTerminalOutcome.Completed)
        && StageRequestDigest
            .AsSpan()
            .SequenceEqual(ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(request));
}

internal sealed record TargetStage(
    ZLinkSpotNodeRuntime Node,
    PreparedReservedSpot Spot,
    ZLinkRelocationEnvelope Envelope,
    IReadOnlyList<ZLinkActorRuntimeState> ActorStates,
    string StableType,
    string SourceMeshName,
    RoutingId SourceNodeRid,
    ulong SourceNodeLifecycleGeneration,
    ZLinkLocationOwnerToken SourceOwner,
    string CoordinatorExpectedAuthorityStoreVersion,
    string RelocationReference,
    uint RelocationChecksum,
    TimeSpan ExpiresAt,
    byte[] StageRequestDigest,
    ZLinkSpotRelocationSeal TargetAdmissionSeal,
    IReadOnlyDictionary<ZLinkActorId, ulong> ActorTargetAuthorityOwnerGenerations,
    ulong SourceAuthorityOwnerGeneration,
    ulong TargetAuthorityOwnerGeneration,
    string TargetMeshName,
    ulong TargetNodeLifecycleGeneration,
    ZLinkLocationOwnerToken TargetOwner,
    ulong TargetAttemptGeneration
) : ITargetStageEntry
{
    internal System.Collections.Concurrent.ConcurrentBag<Task> ReplyDeliveryTasks { get; } = new();
    private int _cleanupWarning;

    internal void WarnIncomplete(Func<bool> active)
    {
        if (active() && Interlocked.Exchange(ref _cleanupWarning, 1) == 0)
        {
            ZLinkRuntimeMetrics.RecordPublicationClearFailure(TargetMeshName);
            System.Diagnostics.Trace.TraceWarning(
                $"Relocation {Envelope.AggregateId:N} target cleanup is incomplete."
            );
        }
    }

    internal int RemainingInPass;
    internal Queue<ZLinkAuthorityKey>? PendingNormalization { get; set; }
    internal Dictionary<ZLinkAuthorityKey, Task<bool>> InFlight { get; } = new();
    internal CancellationTokenSource NormalizationStop { get; } = new();
    internal TaskCompletionSource Terminal { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ulong _preparedSpotAuthorityOwnerGeneration = TargetAuthorityOwnerGeneration;
    private readonly IReadOnlyDictionary<
        ZLinkActorId,
        ulong
    > _preparedActorAuthorityOwnerGenerations = ActorTargetAuthorityOwnerGenerations;
    private FrozenDictionary<ZLinkAuthorityKey, ZLinkAuthoritySnapshot>? _authorityPublication;
    internal TimeSpan FollowDuration { get; init; }
    private long _followUntilTicks;

    // A staged Store read can observe commit before publication. Repeated reads and
    // publication retries must keep the same Follow deadline for the entire inventory.
    private TimeSpan FollowUntil()
    {
        var deadline = Stopwatch.GetElapsedTime(0) + FollowDuration;
        var existing = Interlocked.CompareExchange(ref _followUntilTicks, deadline.Ticks, 0);
        return existing == 0 ? deadline : TimeSpan.FromTicks(existing);
    }

    internal ZLinkRelocationOrigin OriginFor(
        ZLinkRelocationParticipantEnvelope participant,
        ulong? committedOwner = null
    ) =>
        new(
            SourceNodeRid,
            SourceNodeLifecycleGeneration,
            participant.AuthorityOwnerGeneration,
            committedOwner ?? TargetAuthorityOwnerGenerationFor(participant),
            committedOwner.HasValue || HasAuthorityPublication ? FollowUntil() : TimeSpan.Zero
        );

    internal ulong TargetOwnerLeaseGeneration => checked((ulong)TargetOwner.LeaseGeneration);
    internal bool HasAuthorityPublication => _authorityPublication is not null;
    public ulong TargetAuthorityOwnerGeneration
    {
        get => ResolveAuthorityOwnerGeneration(SpotParticipant.AuthorityKey);
        init => _preparedSpotAuthorityOwnerGeneration = value;
    }
    public IReadOnlyDictionary<ZLinkActorId, ulong> ActorTargetAuthorityOwnerGenerations
    {
        get => _preparedActorAuthorityOwnerGenerations;
        init => _preparedActorAuthorityOwnerGenerations = value;
    }

    internal void RememberAuthorityPublication(
        IEnumerable<KeyValuePair<ZLinkAuthorityKey, ZLinkAuthoritySnapshot>> publication
    )
    {
        // The local authority admits new binds, so the binding that relocated is committed first,
        // and only once. A repeat after a failure opens the authorities that are still missing.
        _authorityPublication ??= CommitRelocatedBindings(publication.ToFrozenDictionary());
        InstallActorAuthorities();
    }

    internal void InstallActorAuthorities()
    {
        foreach (var actor in ActorStates)
        {
            var origin = new ZLinkRelocationOrigin(
                SourceNodeRid,
                SourceNodeLifecycleGeneration,
                _preparedActorAuthorityOwnerGenerations[actor.RuntimeActorId],
                TargetActorAuthorityOwnerGeneration(actor.RuntimeActorId),
                HasAuthorityPublication ? FollowUntil() : TimeSpan.Zero
            );
            Node.Node.SetLocalActorAuthority(
                actor.NativeActorRef!.Value,
                origin.CommittedOwner,
                origin
            );
        }
    }

    private FrozenDictionary<ZLinkAuthorityKey, ZLinkAuthoritySnapshot> CommitRelocatedBindings(
        FrozenDictionary<ZLinkAuthorityKey, ZLinkAuthoritySnapshot> published
    )
    {
        var actors = ActorStates
            .Select(actor =>
            {
                var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.RuntimeActorId.Value);
                return published.TryGetValue(key, out var authority)
                    ? (State: actor, Ref: actor.NativeActorRef!.Value, Authority: authority)
                    : throw new ZLinkRelocationDataLostException(
                        "Published target authority is missing from its inventory."
                    );
            })
            .ToArray();
        foreach (var actor in actors)
            actor.State.MarkRelocationSessionAuthorityCommitted(
                Envelope.AggregateId.ToString("N"),
                actor.Ref,
                actor.Authority.AuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary(TargetMeshName, nameof(TargetMeshName)),
                TargetNodeLifecycleGeneration,
                TargetOwnerLeaseGeneration
            );
        return published;
    }

    internal ZLinkAuthoritySnapshot GetPublishedActorAuthority(ZLinkActorId actorId) =>
        GetPublishedAuthority(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value));

    internal bool IncludesPublishedAuthority(ZLinkAuthorityKey key) =>
        _authorityPublication?.ContainsKey(key) == true;

    internal ZLinkAuthoritySnapshot GetPublishedAuthority(ZLinkAuthorityKey key) =>
        _authorityPublication is { } published && published.TryGetValue(key, out var actual)
            ? actual
            : throw new ZLinkRelocationDataLostException(
                "Published target authority is missing from its inventory."
            );

    private ulong ResolveAuthorityOwnerGeneration(ZLinkAuthorityKey key)
    {
        if (HasAuthorityPublication)
            return GetPublishedAuthority(key).AuthorityOwnerGeneration;
        if (key == SpotParticipant.AuthorityKey)
            return _preparedSpotAuthorityOwnerGeneration;
        if (
            ZLinkAuthorityKeyCodec.TryDecodeActor(key, out var actorId)
            && _preparedActorAuthorityOwnerGenerations.TryGetValue(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var prepared
            )
        )
            return prepared;
        throw new ZLinkRelocationDataLostException(
            "Prepared target authority is missing from its inventory."
        );
    }

    internal IReadOnlyDictionary<
        ZLinkAuthorityKey,
        ReadOnlyMemory<byte>
    > SourceRecoveries { get; init; } =
        Envelope.Participants.ToDictionary(
            static participant => participant.AuthorityKey,
            static participant => participant.RecoveryPayload
        );

    public int AuthorityPublished;
    public int Published;
    public int AdmissionOpened;
    public int SessionRoutesConverged;
    public Task? AdmissionDrainTask;

    internal Task WaitForAdmittedWorkAsync(CancellationToken cancellationToken) =>
        AdmissionDrainTask?.WaitAsync(cancellationToken) ?? Task.CompletedTask;

    public int AdmittedSpotJobCount;
    public int LocalCatalogPublished;
    public int RelocationReadyDelivered;
    internal Task? RelocatedInitialization { get; set; }
    private readonly ZLinkStateLane _lane = new();
    private Lazy<Task>? _canonicalCutoverWarning;
    private int _sessionRouteConvergenceRunning;
    private ZLinkRelocationParticipantEnvelope? _spotParticipant;
    public SemaphoreSlim PublishGate { get; } = new(1, 1);

    internal async Task RunCanonicalCutoverWarningAsync(Func<Task> warning)
    {
        var operation = await _lane
            .RunAsync(() => _canonicalCutoverWarning ??= new Lazy<Task>(warning))
            .ConfigureAwait(false);
        await operation.Value.ConfigureAwait(false);
    }

    // Reuse the Spot participant resolved from the immutable staged envelope.
    internal ZLinkRelocationParticipantEnvelope SpotParticipant =>
        _spotParticipant ??= Envelope.Participants.Single(static participant =>
            participant.ObjectKind
                is ZLinkPlacementObjectKind.UserSpot
                    or ZLinkPlacementObjectKind.InstanceSpot
        );

    // A stage exists only after every saved record of its Spot has its replay form.
    internal required IReadOnlyList<ZLinkSpotRelocationReplay> SavedRecords { get; init; }

    // The state lane owns the relay list and replaces it with the verified
    // array at cutover. Consumers read through the two snapshots.
    private IReadOnlyList<ZLinkSpotRelocationReplay> HeldRecords { get; set; } =
        new List<ZLinkSpotRelocationReplay>();

    // The saved work of one participant and the records relayed to it.
    internal ZLinkRelocationQueuedJob[] SnapshotAcceptedJobs(
        ZLinkRelocationParticipantEnvelope participant
    ) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
                participant
                    .AcceptedJobs.Concat(
                        HeldRecords
                            .Where(replay => ParticipantKey(replay) == participant.AuthorityKey)
                            .Select(static replay => replay.Job)
                    )
                    .ToArray()
            )
        );

    // The saved records precede the relayed records (relocation flow §4.6).
    internal ZLinkSpotRelocationReplay[] SnapshotSpotReplays() =>
        AwaitStateLane(
            _lane.RunAsync(() =>
                SavedRecords
                    .Concat(
                        HeldRecords.Where(static replay =>
                            replay is not ZLinkSpotRelocationReplay.MemberActor
                        )
                    )
                    .OrderBy(static replay => replay.Job.AcceptedSequence)
                    .ToArray()
            )
        );

    private ZLinkAuthorityKey ParticipantKey(ZLinkSpotRelocationReplay replay) =>
        replay is ZLinkSpotRelocationReplay.MemberActor member
            ? member.Participant
            : SpotParticipant.AuthorityKey;

    // Relocation flow §4.4: a resent batch replaces any partial relay prefix
    // on the same stage once cutover verifies the last declared records.
    internal void ValidateBoundary(ZLinkServiceWireCodec.RelocationCutoverRecord cutover)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var held = HeldRecords;
                var verified = held as ZLinkSpotRelocationReplay[];
                var count = cutover.BoundaryRecordCount;
                if (
                    count > (ulong)held.Count
                    || (verified is not null && count != (ulong)verified.Length)
                )
                    throw new InvalidDataException(
                        $"Command {(byte)WireCommand.RelocationCutover} boundary count does not match the staged relay batch."
                    );

                var batch = held.Skip(held.Count - (int)count);
                if (
                    cutover.BoundaryChecksumCrc32c
                    != ZLinkRelocationBoundaryBatch.ComputeChecksum(
                        batch.Select(static replay =>
                            replay.Job.RequireFrozenRecord().ReceivedBytes
                            ?? throw new InvalidDataException(
                                "The boundary record bytes are missing."
                            )
                        )
                    )
                )
                    throw new InvalidDataException(
                        $"Command {(byte)WireCommand.RelocationCutover} boundary values do not match the staged relay span."
                    );
                if (verified is not null)
                    return;

                // Each record runs behind the saved work of its own participant.
                var sequences = Envelope.Participants.ToDictionary(
                    static participant => participant.AuthorityKey,
                    static participant =>
                        participant
                            .AcceptedJobs.Where(static job => !job.IsJoinRecovery)
                            .Select(static job => job.AcceptedSequence)
                            .DefaultIfEmpty(0UL)
                            .Max()
                );
                var records = batch
                    .Select(replay =>
                    {
                        var key = ParticipantKey(replay);
                        var sequence = sequences[key] = checked(sequences[key] + 1);
                        var job = replay.Job with { AcceptedSequence = sequence };
                        return replay is ZLinkSpotRelocationReplay.MemberActor member
                            ? member with
                            {
                                Job = job,
                                Frame = member.Frame with
                                {
                                    ArrivalIndex = checked((long)sequence),
                                },
                            }
                            : replay with
                            {
                                Job = job,
                            };
                    })
                    .ToArray();
                // The commit follows this verification, so a refused import never commits.
                foreach (
                    var member in records
                        .OfType<ZLinkSpotRelocationReplay.MemberActor>()
                        .GroupBy(static record => record.Participant)
                )
                    ActorStates
                        .Single(state =>
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(state.ActorId)
                            == member.Key
                        )
                        .Handoff.AppendCanonicalMaintenanceImport(
                            Envelope.AggregateId.ToString("N"),
                            member.Select(static record => record.Frame).ToArray()
                        );
                HeldRecords = records;
            })
        );
    }

    private int _abortState;
    private TaskCompletionSource<bool>? _abortCleanup;

    internal TargetStageAbortState AbortState
    {
        get => AwaitStateLane(_lane.RunAsync(() => (TargetStageAbortState)_abortState));
        set => AwaitStateLane(_lane.RunAsync(() => _abortState = (int)value));
    }

    internal bool IsActiveForAdoption(
        ConcurrentDictionary<ZLinkAggregateFence, ITargetStageEntry> staged,
        ZLinkAggregateFence fence
    ) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
                (TargetStageAbortState)_abortState == TargetStageAbortState.Staged
                && staged.TryGetValue(fence, out var current)
                && ReferenceEquals(current, this)
            )
        );

    internal ulong TargetActorAuthorityOwnerGeneration(string actorId) =>
        TargetActorAuthorityOwnerGeneration(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));

    internal ulong TargetActorAuthorityOwnerGeneration(ZLinkActorId actorId) =>
        ResolveAuthorityOwnerGeneration(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value)
        );

    internal ulong TargetAuthorityOwnerGenerationFor(
        ZLinkRelocationParticipantEnvelope participant
    ) => ResolveAuthorityOwnerGeneration(participant.AuthorityKey);

    internal async ValueTask<bool> RunAbortCleanupAsync(Func<ValueTask> cleanup)
    {
        ArgumentNullException.ThrowIfNull(cleanup);
        return await RunAbortCleanupAsync(async () =>
            {
                await cleanup().ConfigureAwait(false);
                return true;
            })
            .ConfigureAwait(false);
    }

    internal async ValueTask<bool> RunAbortCleanupAsync(Func<ValueTask<bool>> cleanup)
    {
        ArgumentNullException.ThrowIfNull(cleanup);
        while (true)
        {
            var preparation = await _lane.RunAsync(PrepareAbortCleanup).ConfigureAwait(false);
            if (preparation.Completed)
                return false;
            if (preparation.Existing is { } existing)
            {
                if (await existing.ConfigureAwait(false))
                    return true;
                continue;
            }

            try
            {
                //  The state transition and placeholder claim happened in turn A.
                //  This callback deliberately runs outside the state lane so it can
                //  re-enter the target runtime without recursive lane admission.
                var removed = await cleanup().ConfigureAwait(false);
                await _lane
                    .RunAsync(() => CompleteAbortCleanup(preparation.Claim!, removed))
                    .ConfigureAwait(false);
                return removed;
            }
            catch (Exception exception)
            {
                await _lane
                    .RunAsync(() => FailAbortCleanup(preparation.Claim!, exception))
                    .ConfigureAwait(false);
                throw;
            }
        }
    }

    internal bool TryBeginSessionRouteConvergence() =>
        Interlocked.CompareExchange(ref _sessionRouteConvergenceRunning, 1, 0) == 0;

    internal void EndSessionRouteConvergence() =>
        Volatile.Write(ref _sessionRouteConvergenceRunning, 0);

    internal ValueTask AppendCanonicalInboundDataAsync(
        ZLinkServiceWireCodec.RelocationDataRecord data
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                HeldRecords is not List<ZLinkSpotRelocationReplay> held
                || Volatile.Read(ref AuthorityPublished) != 0
            )
                throw new InvalidDataException(
                    $"Command {(byte)WireCommand.RelocationData} arrived after target cutover."
                );
            // The verified batch receives its accepted sequences at cutover.
            var job = ZLinkRelocationEnvelopeCodec.ProjectSavedWork(
                order: 0,
                data.FrozenRecord,
                data.Object
            );
            held.Add(ZLinkSpotRelocationReplay.Create(job, SourceMeshName, Envelope.Participants));
        });

    private AbortCleanupPreparation PrepareAbortCleanup()
    {
        if ((TargetStageAbortState)_abortState == TargetStageAbortState.Aborted)
            return new AbortCleanupPreparation(null, null, true);
        if (_abortCleanup is { } existing)
            return new AbortCleanupPreparation(null, existing.Task, false);

        var claim = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _abortState = (int)TargetStageAbortState.Aborting;
        _abortCleanup = claim;
        return new AbortCleanupPreparation(claim, null, false);
    }

    private void CompleteAbortCleanup(TaskCompletionSource<bool> claim, bool removed)
    {
        if (!ReferenceEquals(_abortCleanup, claim))
            throw new InvalidOperationException(
                "Target stage abort cleanup lost its state-lane claim."
            );
        _abortState = (int)(removed ? TargetStageAbortState.Aborted : TargetStageAbortState.Staged);
        _abortCleanup = null;
        claim.TrySetResult(removed);
    }

    private void FailAbortCleanup(TaskCompletionSource<bool> claim, Exception exception)
    {
        if (!ReferenceEquals(_abortCleanup, claim))
            throw new InvalidOperationException(
                "Target stage abort cleanup lost its state-lane claim."
            );
        // Preserve the old retry contract: a failed callback leaves the stage
        // aborting, but releases the placeholder so the next attempt can own it.
        _abortCleanup = null;
        claim.TrySetException(exception);
    }

    private sealed record AbortCleanupPreparation(
        TaskCompletionSource<bool>? Claim,
        Task<bool>? Existing,
        bool Completed
    );

    internal bool Matches(ZLinkCanonicalSpotStageContext request, RoutingId sourceNodeRid) =>
        SourceNodeRid == sourceNodeRid
        && StageRequestDigest
            .AsSpan()
            .SequenceEqual(ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(request));
}
