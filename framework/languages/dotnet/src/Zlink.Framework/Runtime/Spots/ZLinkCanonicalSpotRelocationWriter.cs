using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkCanonicalSpotRelocationWriter
{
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
            spot.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                ? 0
                : spot.AuthorityOwnerGeneration
        );
        using var stream = new MemoryStream();
        var projection = new ZLinkRelocationEnvelopeCodec.CanonicalStreamProjection();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
            stream,
            inventory.AggregateId,
            identity,
            applicationVersion,
            projection
        );
        for (var index = 0; index < ordered.Length; index++)
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
                stream,
                new()
                {
                    ApplicationState = new()
                    {
                        ParticipantId = checked((ulong)index + 1),
                        ApplicationState = new(),
                    },
                },
                ordered[index].ApplicationState,
                projection
            );

        for (var index = 0; index < ordered.Length; index++)
        {
            var participant = ordered[index];
            var participantId = checked((ulong)index + 1);
            foreach (
                var job in participant.AcceptedJobs.OrderBy(static job => job.AcceptedSequence)
            )
            {
                if (participant == spot)
                {
                    var work = CreateAcceptedRecord(job, spotId, spot, targetNodeRid);
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                        stream,
                        participantId,
                        new(job.AcceptedSequence, work),
                        projection
                    );
                }
                else
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                        stream,
                        participantId,
                        job,
                        projection
                    );
            }
        }

        var snapshots = spot
            .LogicalTimers.Select(timer =>
                (Timer: timer, Snapshot: ZLinkSpotTimerRelocationCodec.Decode(timer))
            )
            .ToArray();
        foreach (
            var snapshot in snapshots.OrderBy(
                static item => item.Timer.TimerId,
                StringComparer.Ordinal
            )
        )
        {
            var timer = snapshot.Snapshot.Timer;
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
                stream,
                new()
                {
                    TimerRegistration = new()
                    {
                        ParticipantId = spotParticipantId,
                        Name = timer.Name,
                        HandlerType =
                            snapshot.Snapshot.HandlerType.AssemblyQualifiedName
                            ?? snapshot.Snapshot.HandlerType.FullName
                            ?? snapshot.Snapshot.HandlerType.Name,
                        PeriodMilliseconds = checked(
                            (ulong)Math.Max(1, Math.Ceiling(timer.Period.TotalMilliseconds))
                        ),
                        OverrunPolicy = ZLinkServiceWireCodec.ToWireTimerOverrunPolicy(
                            timer.Options.OverrunPolicy
                        ),
                        MaxCatchUpTicks = checked(
                            (ulong)Math.Max(1, timer.Options.MaxCatchUpTicks)
                        ),
                        StopOnUnhandledException = timer.Options.StopOnUnhandledException,
                        LastCompletedDeliveryIndex = timer.DeliveryIndex,
                        LastCompletedScheduledIndex = timer.LastScheduledIndex,
                        NextScheduledAtUnixMilliseconds = checked(
                            (ulong)
                                (
                                    timer.NextScheduledAt ?? timer.StartedAt + timer.Period
                                ).ToUnixTimeMilliseconds()
                        ),
                    },
                },
                default,
                projection
            );
        }
        foreach (
            var snapshot in snapshots
                .Where(static item => item.Snapshot.Timer.PendingTick.HasValue)
                .OrderBy(static item => item.Timer.PendingAcceptedSequence)
        )
        {
            var tick = snapshot.Snapshot.Timer.PendingTick!.Value;
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
                stream,
                new()
                {
                    PendingTimerTick = new()
                    {
                        ParticipantId = spotParticipantId,
                        Order = snapshot.Timer.PendingAcceptedSequence,
                        TimerName = snapshot.Timer.TimerId,
                        DeliveryIndex = tick.DeliveryIndex,
                        ScheduledIndex = tick.ScheduledIndex,
                        ScheduledAtUnixMilliseconds = checked(
                            (ulong)tick.ScheduledAt.ToUnixTimeMilliseconds()
                        ),
                        SkippedTicks = tick.SkippedTicks,
                    },
                },
                default,
                projection
            );
        }
        for (var index = 0; index < ordered.Length; index++)
            if (ordered[index].SessionBinding is { } binding)
                ZLinkRelocationEnvelopeCodec.WriteStreamBinding(
                    stream,
                    checked((ulong)index + 1),
                    binding,
                    projection
                );
        var canonical = projection.Complete(inventory.InventoryDigest) with
        {
            CanonicalLogicalStream = new(stream.ToArray()),
        };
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

    internal static ZLinkServiceWireCodec.FrozenRecord CreateAcceptedRecord(
        ZLinkRelocationQueuedJob job,
        string targetSpotId,
        ZLinkRelocationParticipantEnvelope spot,
        RoutingId targetNodeRid
    )
    {
        if (job.FrozenRecord is { } imported)
            return imported;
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
        var sourceRid = ByteString.CopyFrom(RoutingId.FromHex(source.NodeRid).ToBytes());
        var record = new Pb.FrozenRecord
        {
            Source = string.IsNullOrEmpty(journal.SpotId)
                ? new()
                {
                    Case1 = new()
                    {
                        SourceNodeRid = sourceRid,
                        SourceNodeGeneration = source.NodeGeneration,
                        SourceOwnerId = source.OwnerId,
                        SourceOwnerLeaseGeneration = source.OwnerLeaseGeneration,
                    },
                }
                : new()
                {
                    Case2 = new()
                    {
                        SourceNodeRid = sourceRid,
                        SourceNodeGeneration = source.NodeGeneration,
                        SourceOwnerId = source.OwnerId,
                        SourceOwnerLeaseGeneration = source.OwnerLeaseGeneration,
                        SourceSpotId = journal.SpotId,
                    },
                },
            OperationId =
                journal.OperationId == default
                    ? null
                    : new() { High = journal.OperationId.High, Low = journal.OperationId.Low },
            Metadata = journal.Metadata,
        };
        var targetRid = ByteString.CopyFrom(targetNodeRid.ToBytes());
        if (ready is { } authority)
        {
            record.Body = new()
            {
                Case14 = new()
                {
                    Route = new()
                    {
                        Case1 = new()
                        {
                            TargetNodeRid = targetRid,
                            TargetNodeGeneration = journal.TargetNodeGeneration,
                            TargetSpotId = targetSpotId,
                            Authority = new()
                            {
                                ObjectGeneration = spot.ObjectGeneration,
                                OwnerId = authority.OwnerId,
                                AuthorityOwnerGeneration = journal.AuthorityOwnerGeneration,
                                LeaseGeneration = journal.OwnerLeaseGeneration,
                                StoreVersion = authority.StoreVersion,
                            },
                            InstanceIntent = journal.InstanceIntent,
                        },
                    },
                    SourceNodeGeneration = journal.SourceNodeGeneration,
                    OperationKind = request
                        ? Pb.InstanceOperationKind.Request
                        : Pb.InstanceOperationKind.Send,
                    PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor(),
                },
            };
            if (request)
            {
                record.OperationKind = Pb.MeshOperationKind.InstanceSpotRequest;
                record.ReplyRoute = new() { Case5 = new() { ReplyRouteId = journal.ReplyRouteId } };
            }
            return new(
                record,
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(journal.Parts)
            );
        }

        var header = ZLinkEnvelopeCodec.DecodeHeader(journal.Parts[0].Span, validateFlow: true);
        var descriptor = new Pb.PayloadDescriptor
        {
            PacketName = header.MessageName,
            ContentType = header.ContentType,
        };
        var fence = new Pb.SpotRouteFence
        {
            SpotId = targetSpotId,
            SpotObjectGeneration = spot.ObjectGeneration,
            TargetNodeRid = targetRid,
            TargetNodeGeneration = journal.TargetNodeGeneration,
            ExpectedAuthorityOwnerGeneration = journal.AuthorityOwnerGeneration,
            ExpectedOwnerLeaseGeneration = journal.OwnerLeaseGeneration,
        };
        record.Body = request
            ? new()
            {
                Case6 = new() { TargetSpot = fence, PayloadDescriptor = descriptor },
            }
            : new()
            {
                Case5 = new() { TargetSpot = fence, PayloadDescriptor = descriptor },
            };
        if (request)
        {
            record.OperationKind = Pb.MeshOperationKind.SpotRequest;
            record.ReplyRoute = new() { Case3 = new() { ReplyRouteId = journal.ReplyRouteId } };
        }
        return new(record, journal.Parts[1]);
    }
}
