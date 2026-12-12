using System.Security.Cryptography;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkAggregateRelocationParticipant(
    ZLinkRelocationParticipantEnvelope Envelope,
    string ExpectedStoreVersion,
    ZLinkAuthorityGenerationTransition OwnerTransition,
    ReadOnlyMemory<byte> ApplicationAuthorityPayload,
    ReadOnlyMemory<byte> MembershipMutation
);

internal sealed record ZLinkAggregateRelocationRequest(
    Guid AggregateId,
    ulong AggregateGeneration,
    ulong TargetAttemptGeneration,
    IReadOnlyList<ZLinkAggregateRelocationParticipant> Participants,
    ZLinkMeshNodeDescriptorKey TargetDescriptor,
    ulong TargetDescriptorLifecycleGeneration,
    ZLinkCapacityVector Capacity,
    ZLinkLocationOwnerToken TargetOwner,
    ZLinkAuthorityRelocation.CoordinatorFence Source,
    ZLinkRelocationEnvelope? CanonicalEnvelope = null
)
{
    internal IReadOnlyList<ZLinkRelocationCompletionEntry> AcceptedReplies { get; init; } = [];
}

internal sealed record ZLinkAggregateRelocationPublished(
    ZLinkAggregateFence Fence,
    ZLinkRelocationStored Relocation,
    ZLinkRelocationEnvelope Envelope
);

internal sealed class ZLinkAuthorityGenerationExhaustedException(string operation)
    : InvalidOperationException($"Authority generation was exhausted while {operation}.");

internal sealed class ZLinkAggregateRelocationCoordinator(
    IZLinkRuntimeFailureReporter failureReporter,
    IZLinkLocationRepository authorityStore,
    IZLinkRelocationRepository relocationStore
)
{
    private sealed record PublicationState(
        ZLinkAggregateFence Fence,
        ZLinkRelocationStored Relocation,
        ZLinkRelocationEnvelope Envelope,
        ZLinkAggregateRelocationRequest Request,
        ZLinkAuthorityRelocation AuthorityRelocation
    );

    private const int MaxPublicationProbeConcurrency = 64;
    private static readonly TimeSpan Retention = TimeSpan.FromHours(24);

    internal async ValueTask<ZLinkAggregateRelocationPublished> PublishAsync(
        ZLinkAggregateRelocationRequest request,
        CancellationToken cancellationToken = default,
        ZLinkRelocationStored? acceptedRelocation = null
    )
    {
        var publication = await PreparePublicationAsync(
                request,
                acceptedRelocation,
                cancellationToken
            )
            .ConfigureAwait(false);
        return await CommitPublicationAsync(publication, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<PublicationState> PreparePublicationAsync(
        ZLinkAggregateRelocationRequest request,
        ZLinkRelocationStored? acceptedRelocation,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        Validate(request);
        cancellationToken.ThrowIfCancellationRequested();

        // Canonical wire envelopes carry the source-captured inventory digest.
        // Their target-local participant recovery is reconstructed from the
        // source authorities and is deliberately not part of that wire
        // projection, so recomputing the digest here would reject the
        // immutable canonical root.
        var inventoryDigest = request.CanonicalEnvelope is { CanonicalLogicalStream.IsEmpty: false }
            ? request.CanonicalEnvelope.InventoryDigest.ToArray()
            : ZLinkAggregateInventoryDigest.Compute(request.Participants);
        var envelope =
            request.CanonicalEnvelope
            ?? new ZLinkRelocationEnvelope(
                request.AggregateId,
                request.AggregateGeneration,
                inventoryDigest,
                request.Participants.Select(static participant => participant.Envelope).ToArray()
            );
        var relocation = new ZLinkAuthorityRelocation(
            envelope.AggregateId,
            Pb.RelocationPhase.Prepared,
            request.Source.Identity,
            new(
                request.TargetDescriptor.Rid.ToHex(),
                request.TargetDescriptorLifecycleGeneration,
                request.TargetOwner.OwnerId,
                checked((ulong)request.TargetOwner.LeaseGeneration),
                request.TargetAttemptGeneration
            ),
            request.Source,
            Convert.ToHexString(inventoryDigest).ToLowerInvariant(),
            checked((ulong)envelope.CanonicalApplicationVersion)
        );
        var ownsStoredRoot = acceptedRelocation is null;
        var stored =
            acceptedRelocation
            ?? (
                await ZLinkRelocationTreeStore
                    .PutAsync(relocationStore, envelope, Retention, cancellationToken)
                    .ConfigureAwait(false)
            ).Root;
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        try
        {
            var restored = await ZLinkRelocationTreeStore
                .GetAsync(
                    relocationStore,
                    stored.Reference,
                    stored.ChecksumCrc32c,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                restored.AggregateId != envelope.AggregateId
                || (
                    envelope.CanonicalLogicalStream.IsEmpty
                        ? restored.AggregateGeneration != envelope.AggregateGeneration
                        : restored.CanonicalApplicationVersion
                            != envelope.CanonicalApplicationVersion
                )
                || !restored.InventoryDigest.Span.SequenceEqual(inventoryDigest.AsSpan())
            )
                throw new ZLinkRelocationDataLostException(
                    "Relocation Store did not preserve the aggregate root."
                );

            var publicationParticipants = request
                .Participants.Select(participant => new ZLinkAggregateParticipant(
                    participant.Envelope.AuthorityKey,
                    participant.ExpectedStoreVersion,
                    participant.OwnerTransition,
                    participant.ApplicationAuthorityPayload,
                    participant.MembershipMutation
                ))
                .ToArray();
            var prepare = await authorityStore
                .PrepareAggregateAsync(
                    new ZLinkAggregatePrepareRequest(
                        request.AggregateId,
                        request.AggregateGeneration,
                        publicationParticipants,
                        inventoryDigest,
                        request.TargetDescriptor,
                        request.TargetDescriptorLifecycleGeneration,
                        request.Capacity,
                        request.TargetOwner
                    )
                    {
                        Relocation = relocation,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            switch (prepare)
            {
                case ZLinkAggregatePrepareResult.Prepared value:
                    fence = value.Fence;
                    break;
                case ZLinkAggregatePrepareResult.AlreadyPrepared value:
                    fence = value.Fence;
                    break;
                case ZLinkAggregatePrepareResult.GenerationExhausted:
                    throw new ZLinkAuthorityGenerationExhaustedException(
                        "preparing an aggregate relocation"
                    );
                default:
                    throw new ZLinkRelocationTargetSettledException(
                        "The aggregate relocation prepare was rejected."
                    );
            }

            return new PublicationState(fence, stored, envelope, request, relocation);
        }
        catch
        {
            var publication = await ProbePublicationAsync(request, relocation, cancellationToken)
                .ConfigureAwait(false);
            if (publication.State == AggregatePublicationProbe.Published)
                return new PublicationState(fence, stored, envelope, request, relocation);
            if (publication.State == AggregatePublicationProbe.Unknown)
                throw;

            // Prepare may fail after the provider has claimed the aggregate
            // staging row or installed participant fences. The local
            // The absence of a returned prepare result does not prove that
            // no authority state changed.
            // Delete the immutable payload only after the authority provider
            // confirms that the deterministic aggregate fence was aborted.
            var safeToDelete = false;
            try
            {
                var abort = await authorityStore
                    .AbortAggregateAsync(fence, cancellationToken)
                    .ConfigureAwait(false);
                safeToDelete =
                    abort
                        is ZLinkAggregateAbortResult.Aborted
                            or ZLinkAggregateAbortResult.AlreadyAborted;
            }
            catch (Exception exception)
            {
                // An ambiguous authority state keeps the immutable root
                // available for provider reconciliation and recovery.
                failureReporter.ReportRuntimeTaskException(
                    nameof(PreparePublicationAsync),
                    exception
                );
            }
            if (safeToDelete && ownsStoredRoot)
                await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
            throw;
        }
    }

    private async ValueTask<ZLinkAggregateRelocationPublished> CommitPublicationAsync(
        PublicationState publication,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            await ZLinkRelocationTreeStore
                .RenewTreeAsync(
                    relocationStore,
                    publication.Relocation.Reference,
                    publication.Relocation.ChecksumCrc32c,
                    Retention,
                    cancellationToken
                )
                .ConfigureAwait(false);
            var commit = await authorityStore
                .CommitAggregateAsync(
                    publication.Fence,
                    publication.Request.AcceptedReplies,
                    cancellationToken,
                    new ZLinkAggregateCommitAttempt(
                        RepresentativeKey(publication.Request),
                        publication.Request.TargetAttemptGeneration
                    )
                )
                .ConfigureAwait(false);
            if (commit == ZLinkAggregateCommitResult.GenerationExhausted)
                throw new ZLinkAuthorityGenerationExhaustedException(
                    "committing an aggregate relocation"
                );
            if (
                commit
                is not (
                    ZLinkAggregateCommitResult.Committed
                    or ZLinkAggregateCommitResult.AlreadyCommitted
                )
            )
                throw new ZLinkRelocationTargetSettledException(
                    $"The aggregate relocation commit failed with '{commit}'."
                );
        }
        catch
        {
            if (
                (
                    await ProbePublicationAsync(
                            publication.Request,
                            publication.AuthorityRelocation,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                ).State != AggregatePublicationProbe.Published
            )
                throw;
        }

        return new ZLinkAggregateRelocationPublished(
            publication.Fence,
            publication.Relocation,
            publication.Envelope
        );
    }

    internal static bool IsExactNormalizedTargetAuthority(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkRelocationParticipantEnvelope participant,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        ulong targetDescriptorLifecycleGeneration,
        ZLinkLocationOwnerToken targetOwner,
        bool allowCurrentAuthorityGeneration = false
    )
    {
        if (
            snapshot.Relocation is not null
            || ZLinkRelocationAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out _)
            || snapshot.Allocation.ObjectKind != participant.ObjectKind
            || snapshot.Allocation.Descriptor != targetDescriptor
            || snapshot.Allocation.DescriptorLifecycleGeneration
                != targetDescriptorLifecycleGeneration
            || snapshot.OwnerId != targetOwner.OwnerId
            || snapshot.OwnerLeaseGeneration != targetOwner.LeaseGeneration
            || snapshot.ObjectGeneration != participant.ObjectGeneration
            || participant.AuthorityOwnerGeneration is 0 or > long.MaxValue
            || (
                allowCurrentAuthorityGeneration
                    ? snapshot.AuthorityOwnerGeneration < participant.AuthorityOwnerGeneration
                    : snapshot.AuthorityOwnerGeneration <= participant.AuthorityOwnerGeneration
            )
        )
            return false;

        ZLinkCanonicalParticipantRecovery recovery;
        try
        {
            recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
                participant.RecoveryPayload.Span
            );
        }
        catch (Exception error)
            when (error is InvalidDataException or ArgumentException or OverflowException)
        {
            return false;
        }
        if (
            recovery.AuthorityKey != participant.AuthorityKey
            || recovery.ObjectKind != participant.ObjectKind
            || recovery.ObjectGeneration != participant.ObjectGeneration
            || recovery.AuthorityOwnerGeneration != participant.AuthorityOwnerGeneration
            || snapshot.Allocation.StableType != recovery.StableType
        )
            return false;

        var committed = ZLinkAggregateParticipantPayload.Commit(
            participant.ObjectKind,
            ZLinkAuthorityGenerationTransition.NewOwner,
            recovery.AuthorityPayload.Span,
            targetOwner,
            targetDescriptor,
            targetDescriptorLifecycleGeneration
        );
        var expected = ZLinkSpotRetireTargetRuntime.BuildSteadyAuthorityPayload(
            participant.ObjectKind,
            committed
        );
        return snapshot.Payload.Span.SequenceEqual(expected.Span);
    }

    private static ZLinkAuthorityKey RepresentativeKey(ZLinkAggregateRelocationRequest request) =>
        request
            .Participants[
                ZLinkAuthorityKeyCodec.RelocationRepresentativeIndex(
                    request.Participants,
                    static participant => participant.Envelope.AuthorityKey
                )
            ]
            .Envelope
            .AuthorityKey;

    private async ValueTask<AggregatePublicationProbeResult> ProbePublicationAsync(
        ZLinkAggregateRelocationRequest request,
        ZLinkAuthorityRelocation relocation,
        CancellationToken cancellationToken
    )
    {
        var participants = request.Participants;
        var representative = RepresentativeKey(request);
        var results = new AggregatePublicationProbe[participants.Count];
        try
        {
            await Parallel
                .ForEachAsync(
                    Enumerable.Range(0, participants.Count),
                    new ParallelOptions
                    {
                        MaxDegreeOfParallelism = MaxPublicationProbeConcurrency,
                        CancellationToken = cancellationToken,
                    },
                    async (index, token) =>
                    {
                        var participant = participants[index];
                        var read = await authorityStore
                            .ReadAuthorityAsync(participant.Envelope.AuthorityKey, token)
                            .ConfigureAwait(false);
                        var isRepresentative = participant.Envelope.AuthorityKey == representative;
                        if (
                            read is ZLinkAuthorityReadResult.Found found
                            && ZLinkAuthorityRelocation.MatchesCommittedTarget(
                                found.Snapshot,
                                relocation.RelocationId,
                                isRepresentative ? relocation.Target!.AttemptGeneration : null
                            )
                            && found.Snapshot.Relocation!.Target?.Identity
                                == relocation.Target!.Identity
                            && found.Snapshot.Relocation.SourceInventorySha256
                                == relocation.SourceInventorySha256
                            && found.Snapshot.Payload.Span.SequenceEqual(
                                ZLinkAggregateParticipantPayload.Commit(
                                    participant.Envelope.ObjectKind,
                                    participant.OwnerTransition,
                                    participant.ApplicationAuthorityPayload.Span,
                                    request.TargetOwner,
                                    request.TargetDescriptor,
                                    request.TargetDescriptorLifecycleGeneration
                                )
                            )
                        )
                        {
                            results[index] = AggregatePublicationProbe.Published;
                        }
                        else if (
                            isRepresentative
                            && read
                                is ZLinkAuthorityReadResult.Found
                                {
                                    Snapshot.Relocation:
                                    { Phase: Pb.RelocationPhase.Prepared } prepared,
                                }
                            && prepared.RelocationId == relocation.RelocationId
                            && prepared.Target is { } preparedTarget
                            && preparedTarget.AttemptGeneration != request.TargetAttemptGeneration
                        )
                        {
                            results[index] = AggregatePublicationProbe.Unknown;
                        }
                        else
                        {
                            results[index] = AggregatePublicationProbe.NotPublished;
                        }
                    }
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failureReporter.ReportRuntimeTaskException(nameof(ProbePublicationAsync), exception);
            return AggregatePublicationProbeResult.Unknown;
        }

        if (results.All(static result => result == AggregatePublicationProbe.Published))
            return AggregatePublicationProbeResult.Published;
        if (results.All(static result => result == AggregatePublicationProbe.NotPublished))
            return AggregatePublicationProbeResult.NotPublished;
        return AggregatePublicationProbeResult.Unknown;
    }

    private enum AggregatePublicationProbe
    {
        Unknown = 0,
        Published = 1,
        NotPublished = 2,
    }

    private sealed record AggregatePublicationProbeResult(AggregatePublicationProbe State)
    {
        internal static AggregatePublicationProbeResult Unknown { get; } =
            new(AggregatePublicationProbe.Unknown);

        internal static AggregatePublicationProbeResult Published { get; } =
            new(AggregatePublicationProbe.Published);

        internal static AggregatePublicationProbeResult NotPublished { get; } =
            new(AggregatePublicationProbe.NotPublished);
    }

    private async ValueTask DeleteOrphanAsync(string reference)
    {
        try
        {
            await ZLinkRelocationTreeStore
                .DeleteTreeAsync(relocationStore, reference, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failureReporter.ReportRuntimeTaskException(nameof(DeleteOrphanAsync), exception);
        }
    }

    private static void Validate(ZLinkAggregateRelocationRequest request)
    {
        if (request.AggregateId == Guid.Empty)
            throw new ArgumentException("The aggregate id must not be empty.", nameof(request));
        if (
            request.AggregateGeneration is 0 or >= long.MaxValue
            || request.TargetAttemptGeneration is 0 or > long.MaxValue
        )
            throw new ArgumentOutOfRangeException(nameof(request));
        if (request.TargetOwner.LeaseGeneration <= 0)
            throw new ArgumentOutOfRangeException(nameof(request));
        if (request.Participants.Count < 1)
            throw new ArgumentOutOfRangeException(nameof(request));
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var participant in request.Participants)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(participant.ExpectedStoreVersion);
            if (!keys.Add(participant.Envelope.AuthorityKey.Value))
                throw new ArgumentException(
                    "Aggregate participant keys must be unique.",
                    nameof(request)
                );
        }
    }
}

internal static class ZLinkAggregateInventoryDigest
{
    internal static byte[] Compute(IReadOnlyList<ZLinkAggregateRelocationParticipant> participants)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        foreach (
            var participant in participants.OrderBy(
                static value => value.Envelope.AuthorityKey.Value,
                StringComparer.Ordinal
            )
        )
        {
            WriteString(writer, participant.Envelope.AuthorityKey.Value);
            writer.Write((byte)participant.Envelope.ObjectKind);
            writer.Write(participant.Envelope.ObjectGeneration);
            writer.Write(participant.Envelope.AuthorityOwnerGeneration);
            WriteString(writer, participant.ExpectedStoreVersion);
            writer.Write((byte)participant.OwnerTransition);
            WriteBytes(writer, participant.ApplicationAuthorityPayload.Span);
            WriteBytes(writer, participant.MembershipMutation.Span);
        }
        writer.Flush();
        return SHA256.HashData(stream.GetBuffer().AsSpan(0, checked((int)stream.Length)));
    }

    private static void WriteString(BinaryWriter writer, string value)
    {
        var encoded = Encoding.UTF8.GetBytes(value);
        writer.Write(encoded.Length);
        writer.Write(encoded);
    }

    private static void WriteBytes(BinaryWriter writer, ReadOnlySpan<byte> value)
    {
        writer.Write(value.Length);
        writer.Write(value);
    }
}
