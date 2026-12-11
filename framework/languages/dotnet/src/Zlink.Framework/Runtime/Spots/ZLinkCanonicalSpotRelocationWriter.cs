using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkCanonicalSpotRelocationWriter
{
    private static readonly Wire.DecodeContext WireContext =
        ZLinkRelocationEnvelopeCodec.FrozenWireContext(int.MaxValue);

    internal static ZLinkRelocationEnvelope CreateInitial(
        ZLinkRelocationEnvelope inventory,
        string spotId,
        string stableType,
        RoutingId targetNodeRid,
        long applicationVersion
    )
    {
        if (applicationVersion < 0)
            throw new ArgumentOutOfRangeException(nameof(applicationVersion));
        var ordered = inventory
            .Participants.OrderBy(
                static participant => participant.AuthorityKey.Value,
                StringComparer.Ordinal
            )
            .ToArray();
        var spot = ordered.Single(static participant =>
            participant.ObjectKind
                is ZLinkPlacementObjectKind.UserSpot
                    or ZLinkPlacementObjectKind.InstanceSpot
        );
        var spotParticipantId = checked((ulong)Array.IndexOf(ordered, spot) + 1);
        var identity = new ZLinkServiceWireCodec.RelocationObjectRecord(
            (byte)spot.ObjectKind,
            spot.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot ? stableType : string.Empty,
            spotId,
            spot.ObjectGeneration,
            spot.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot ? 0 : spot.AuthorityOwnerGeneration
        );
        using var stream = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(stream, inventory.AggregateId, identity, applicationVersion);
        for (var index = 0; index < ordered.Length; index++)
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(stream, new()
            {
                ApplicationState = new()
                {
                    ParticipantId = checked((ulong)index + 1),
                    ApplicationState = new(),
                },
            }, ordered[index].ApplicationState.Span);

        for (var index = 0; index < ordered.Length; index++)
        {
            var participant = ordered[index];
            var participantId = checked((ulong)index + 1);
            foreach (var job in participant.AcceptedJobs.OrderBy(static job => job.AcceptedSequence))
            {
                if (participant == spot)
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(stream, participantId, job.AcceptedSequence,
                        ZLinkFrozenRecordCodec.Encode(CreateAcceptedRecord(job, spotId, spot, targetNodeRid)));
                else
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(stream, participantId, job);
            }
        }

        var snapshots = spot.LogicalTimers.Select(timer =>
            (Timer: timer, Snapshot: ZLinkSpotTimerRelocationCodec.Decode(timer))
        ).ToArray();
        foreach (var snapshot in snapshots.OrderBy(static item => item.Timer.TimerId, StringComparer.Ordinal))
        {
            var timer = snapshot.Snapshot.Timer;
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(stream, new()
            {
                TimerRegistration = new()
                {
                    ParticipantId = spotParticipantId,
                    Name = timer.Name,
                    HandlerType = snapshot.Snapshot.HandlerType.AssemblyQualifiedName
                        ?? snapshot.Snapshot.HandlerType.FullName
                        ?? snapshot.Snapshot.HandlerType.Name,
                    PeriodMilliseconds = checked((ulong)Math.Max(1, Math.Ceiling(timer.Period.TotalMilliseconds))),
                    OverrunPolicy = (Pb.TimerOverrunPolicyKind)((int)timer.Options.OverrunPolicy + 1),
                    MaxCatchUpTicks = checked((ulong)Math.Max(1, timer.Options.MaxCatchUpTicks)),
                    StopOnUnhandledException = timer.Options.StopOnUnhandledException,
                    LastCompletedDeliveryIndex = timer.DeliveryIndex,
                    LastCompletedScheduledIndex = timer.LastScheduledIndex,
                    NextScheduledAtUnixMilliseconds = checked((ulong)
                        (timer.NextScheduledAt ?? timer.StartedAt + timer.Period).ToUnixTimeMilliseconds()),
                },
            }, []);
        }
        foreach (var snapshot in snapshots.Where(static item => item.Snapshot.Timer.PendingTick.HasValue)
            .OrderBy(static item => item.Timer.PendingAcceptedSequence))
        {
            var tick = snapshot.Snapshot.Timer.PendingTick!.Value;
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(stream, new()
            {
                PendingTimerTick = new()
                {
                    ParticipantId = spotParticipantId,
                    Order = snapshot.Timer.PendingAcceptedSequence,
                    TimerName = snapshot.Timer.TimerId,
                    DeliveryIndex = tick.DeliveryIndex,
                    ScheduledIndex = tick.ScheduledIndex,
                    ScheduledAtUnixMilliseconds = checked((ulong)tick.ScheduledAt.ToUnixTimeMilliseconds()),
                    SkippedTicks = tick.SkippedTicks,
                },
            }, []);
        }
        for (var index = 0; index < ordered.Length; index++)
            if (ordered[index].SessionBinding is { } binding)
                ZLinkRelocationEnvelopeCodec.WriteStreamBinding(stream, checked((ulong)index + 1), binding);
        var canonical = ZLinkRelocationEnvelopeCodec.DecodeOwned(stream.ToArray(), inventory.InventoryDigest);
        var projected = ordered
            .Select(
                (participant, index) =>
                {
                    var state = canonical.Participants[index];
                    return participant with
                    {
                        AcceptedJobs = state.AcceptedJobs,
                        LogicalTimers = state.LogicalTimers,
                        CompletionPayload = participant.CompletionPayload,
                        CanonicalParticipantId = state.CanonicalParticipantId,
                        SessionBinding = state.SessionBinding,
                    };
                }
            )
            .ToArray();
        return inventory with
        {
            Participants = projected,
            CanonicalLogicalStream = canonical.CanonicalLogicalStream,
            CanonicalRelocationHigh = canonical.CanonicalRelocationHigh,
            CanonicalRelocationLow = canonical.CanonicalRelocationLow,
            CanonicalApplicationVersion = canonical.CanonicalApplicationVersion,
        };
    }

    internal static byte[] EncodeAcceptedJob(
        ZLinkRelocationQueuedJob job,
        string targetSpotId,
        ZLinkRelocationParticipantEnvelope spot,
        RoutingId targetNodeRid
    ) =>
        Wire.EncodeFrozenRecord(
            CreateAcceptedRecord(job, targetSpotId, spot, targetNodeRid),
            WireContext
        );

    private static Wire.FrozenRecord CreateAcceptedRecord(
        ZLinkRelocationQueuedJob job,
        string targetSpotId,
        ZLinkRelocationParticipantEnvelope spot,
        RoutingId targetNodeRid
    )
    {
        var journal = ZLinkSpotAcceptedJournal.Decode(job.Payload.Span);
        var source =
            job.RequestSource
            ?? throw new ZLinkRelocationDataLostException(
                "Accepted request source fence was not captured."
            );
        var ready = journal.ReadyInstanceAuthority;
        if (journal.SourceNodeGeneration == 0 || (ready is null && journal.OperationId == default))
            throw new ZLinkRelocationDataLostException(
                "Accepted request operation fence was not captured."
            );
        if (journal.Parts.Count != 2)
            throw new InvalidDataException(
                "Canonical accepted application payload must contain header and body parts."
            );
        var request = journal.ReplyRouteId != 0;
        // Preserve the pre-existing ordinary Spot journal representation.
        var rid = new Wire.Rid(
            ready is null ? RoutingId.From(source.NodeRid) : RoutingId.FromHex(source.NodeRid)
        );
        var generation = new Wire.NonzeroU64(source.NodeGeneration);
        Wire.FrozenSourceIdentity sourceIdentity = string.IsNullOrEmpty(journal.SpotId)
            ? new Wire.FrozenSourceIdentityCase0(
                Wire.FrozenSourceKind.Node,
                rid,
                generation,
                new(source.OwnerId),
                new(source.OwnerLeaseGeneration)
            )
            : new Wire.FrozenSourceIdentityCase1(
                Wire.FrozenSourceKind.Spot,
                rid,
                generation,
                new(source.OwnerId),
                new(source.OwnerLeaseGeneration),
                new(journal.SpotId)
            );
        Wire.MetadataFrame? metadata =
            journal.Metadata.Values.Count == 0
                ? null
                : new(
                    journal
                        .Metadata.Values.OrderBy(static pair => pair.Key, StringComparer.Ordinal)
                        .Select(static pair => new Wire.MetadataEntry(
                            new(pair.Key),
                            new(pair.Value)
                        ))
                        .ToArray()
                );
        var hasMetadata = metadata.HasValue ? Wire.Bool8.True : Wire.Bool8.False;
        var operation = new Wire.OperationIdOrZero(
            new(journal.OperationId.High),
            new(journal.OperationId.Low)
        );
        if (ready is { } authority)
            return new(
                Wire.MeshRecordKind.InstanceSpotActivation,
                sourceIdentity,
                hasMetadata,
                metadata,
                operation,
                request ? Wire.MeshOperationKind.InstanceSpotRequest : Wire.MeshOperationKind.None,
                request
                    ? new Wire.FrozenReplyRouteCase4(new(journal.ReplyRouteId))
                    : new Wire.FrozenReplyRouteOtherwise(),
                new Wire.FrozenRecordBodyCase13(
                    new Wire.InstanceRouteV1Case0(
                        Wire.InstanceRouteKind.Ready,
                        new(targetNodeRid),
                        new(journal.TargetNodeGeneration),
                        new(targetSpotId),
                        new(
                            new(spot.ObjectGeneration),
                            new(authority.OwnerId),
                            new(journal.AuthorityOwnerGeneration),
                            new(journal.OwnerLeaseGeneration),
                            new(authority.StoreVersion)
                        ),
                        journal.InstanceIntent ? Wire.Bool8.True : Wire.Bool8.False
                    ),
                    new(journal.SourceNodeGeneration),
                    request ? Wire.InstanceOperationKind.Request : Wire.InstanceOperationKind.Send,
                    Wire.DecodeApplicationPayloadEnvelopeV1(
                        ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
                            journal.Parts
                        ),
                        WireContext
                    )
                )
            );
        var header = ZLinkEnvelopeCodec.DecodeHeader(journal.Parts[0].Span, validateFlow: true);
        var payload = new Wire.ApplicationPayloadEnvelopeV1(
            new(header.MessageName),
            new(header.ContentType),
            new(journal.Parts[1].ToArray())
        );
        var fence = new Wire.SpotRouteFence(
            new(new(targetSpotId), new(spot.ObjectGeneration)),
            new(RoutingId.From(targetNodeRid.ToHex())),
            new(journal.TargetNodeGeneration),
            new(journal.AuthorityOwnerGeneration),
            new(journal.OwnerLeaseGeneration)
        );
        return new(
            request ? Wire.MeshRecordKind.SpotRequest : Wire.MeshRecordKind.SpotSend,
            sourceIdentity,
            hasMetadata,
            metadata,
            operation,
            request ? Wire.MeshOperationKind.SpotRequest : Wire.MeshOperationKind.None,
            request
                ? new Wire.FrozenReplyRouteCase2(new(journal.ReplyRouteId))
                : new Wire.FrozenReplyRouteOtherwise(),
            request
                ? new Wire.FrozenRecordBodyCase5(fence, payload)
                : new Wire.FrozenRecordBodyCase4(fence, payload)
        );
    }
}
