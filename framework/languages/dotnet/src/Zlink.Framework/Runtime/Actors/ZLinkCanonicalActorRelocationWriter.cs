using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Actors;

/// <summary>
/// Projects the standalone Actor inventory into the canonical relocation root.
/// Saved-work records remain byte-exact in their participant order.
/// </summary>
internal static class ZLinkCanonicalActorRelocationWriter
{
    // A standalone Actor relocation envelope has one participant. Its
    // participantId is that inventory index plus one (relocation-flow §4.2).
    internal const ulong ParticipantId = 1;

    internal static ZLinkRelocationEnvelope CreateInitial(
        ZLinkRelocationEnvelope inventory,
        long applicationVersion
    )
    {
        ArgumentNullException.ThrowIfNull(inventory);
        if (applicationVersion < 0)
            throw new ArgumentOutOfRangeException(nameof(applicationVersion));
        var participant = inventory.Participants.Single();
        if (participant.ObjectKind != ZLinkPlacementObjectKind.Actor)
            throw new ArgumentException(
                "Canonical standalone Actor relocation requires one Actor participant.",
                nameof(inventory)
            );
        if (
            !ZLinkActorAuthorityPayloadCodec.TryGetActorId(
                participant.AuthorityKey,
                out var actorId
            )
        )
            throw new ZLinkRelocationDataLostException(
                "Canonical standalone Actor relocation has an invalid authority key."
            );

        var accepted = participant
            .AcceptedJobs.OrderBy(static job => job.AcceptedSequence)
            .ToList();
        // Older in-process roots carried the routed-join recovery in ZLRP.
        // The frozen kind-1 body cannot carry that private field, so project a
        // valid record into saved-work before serialization. New producers
        // already do this in CreateImmutableRoot and are left byte-for-byte
        // unchanged.
        if (
            !participant.RecoveryPayload.IsEmpty
            && !accepted.Any(static job =>
                ZLinkActorRemoteJoinRecoverySavedWork.TryDecode(job.Payload.Span, out _, out _)
            )
            && TryReadLegacyRemoteJoinRecovery(
                participant.RecoveryPayload.Span,
                out var source,
                out var remote
            )
        )
        {
            accepted.Add(
                ZLinkActorRemoteJoinRecoverySavedWork.Create(
                    accepted.Count == 0 ? 1UL : checked(accepted[^1].AcceptedSequence + 1),
                    source,
                    remote
                )
            );
        }
        using var stream = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(stream, inventory.AggregateId,
            new((byte)ZLinkPlacementObjectKind.Actor, string.Empty, actorId, participant.ObjectGeneration,
                participant.AuthorityOwnerGeneration), applicationVersion);
        ZLinkRelocationEnvelopeCodec.WriteStreamRecord(stream, new()
        {
            ApplicationState = new() { ParticipantId = ParticipantId, ApplicationState = new() },
        }, participant.ApplicationState.Span);
        foreach (var job in accepted)
            ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(stream, ParticipantId, job);
        if (participant.SessionBinding is { } binding)
            ZLinkRelocationEnvelopeCodec.WriteStreamBinding(stream, ParticipantId, binding);
        var canonical = ZLinkRelocationEnvelopeCodec.DecodeOwned(stream.ToArray(), inventory.InventoryDigest);
        var projected = canonical.Participants.Single() with
        {
            AuthorityKey = participant.AuthorityKey,
            RecoveryPayload = participant.RecoveryPayload,
            CompletionPayload = participant.CompletionPayload,
        };
        return inventory with
        {
            Participants = [projected],
            CanonicalLogicalStream = canonical.CanonicalLogicalStream,
            CanonicalRelocationHigh = canonical.CanonicalRelocationHigh,
            CanonicalRelocationLow = canonical.CanonicalRelocationLow,
            CanonicalApplicationVersion = canonical.CanonicalApplicationVersion,
        };
    }

    private static bool TryReadLegacyRemoteJoinRecovery(
        ReadOnlySpan<byte> encoded,
        out ZLinkActorRelocationSourceFence source,
        out ReadOnlyMemory<byte> remote
    )
    {
        source = default!;
        remote = default;
        try
        {
            var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(encoded);
            source = ZLinkActorRelocationSourceFenceCodec.Decode(recovery.MembershipMutation.Span);
            if (recovery.OperationRecovery.IsEmpty && source.LegacyRemoteJoinRecovery.IsEmpty)
                return false;
            remote = ZLinkActorRemoteJoinRecoveryCodec.Encode(
                ZLinkActorRemoteJoinRecoveryCodec.Decode(
                    recovery.OperationRecovery.Span,
                    source.LegacyRemoteJoinRecovery.Span
                )
            );
            return true;
        }
        catch (Exception error)
            when (error
                    is InvalidDataException
                        or EndOfStreamException
                        or ArgumentException
                        or OverflowException
            )
        {
            return false;
        }
    }
}
