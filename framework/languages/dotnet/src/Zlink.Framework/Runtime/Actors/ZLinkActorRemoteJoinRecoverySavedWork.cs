using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Actors;

/// <summary>Canonical saved-work representation for a pending routed Actor join.</summary>
internal static class ZLinkActorRemoteJoinRecoverySavedWork
{
    internal static ZLinkRelocationQueuedJob Create(
        ulong order,
        ZLinkActorRelocationSourceFence source,
        ReadOnlyMemory<byte> encoded
    )
    {
        var (record, attachment) = ZLinkActorRemoteJoinRecoveryCodec.ReadSavedWork(encoded.Span);
        _ = ZLinkActorRemoteJoinRecoveryCodec.Project(
            record.Head,
            attachment,
            out var generatedSource
        );
        if (
            !StringComparer.Ordinal.Equals(source.OwnerId, generatedSource.OwnerId)
            || source.OwnerLeaseGeneration != generatedSource.OwnerLeaseGeneration
            || source.NodeRid != generatedSource.NodeRid
            || source.NodeGeneration != generatedSource.NodeGeneration
        )
            throw new InvalidDataException(
                "Actor Join recovery source fence does not match its frozen record."
            );
        return new ZLinkRelocationQueuedJob(order, record) { JoinRecovery = attachment };
    }

    internal static bool TryReadUnique(
        ZLinkRelocationParticipantEnvelope participant,
        out ZLinkActorRelocationSourceFence source,
        out ZLinkActorRelocationRecoveryRecord recovery
    )
    {
        source = default!;
        recovery = default!;
        var found = false;
        foreach (var job in participant.AcceptedJobs)
        {
            if (!job.IsJoinRecovery)
                continue;
            if (found || job.JoinRecovery is not { } attachment)
                return false;
            recovery = ZLinkActorRemoteJoinRecoveryCodec.Project(
                job.RequireFrozenRecord().Head,
                attachment,
                out source
            );
            found = true;
        }
        return found;
    }
}
