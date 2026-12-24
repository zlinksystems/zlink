using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Spots;

/// <summary>
/// One record that a Spot relocation transfers, in the form its target executes. The target creates this form when it
/// receives the record, so a record it cannot execute fails before the Location Store commit
/// (relocation flow §4.3, §4.4). The parts are slices of the received payload.
/// </summary>
internal abstract record ZLinkSpotRelocationReplay(ZLinkRelocationQueuedJob Job)
{
    internal sealed record Route(
        ZLinkRelocationQueuedJob Job,
        ZLinkSpotAcceptedJournalRecord Journal
    ) : ZLinkSpotRelocationReplay(Job);

    internal sealed record Publish(
        ZLinkRelocationQueuedJob Job,
        ZLinkCanonicalAcceptedPublish Message,
        IReadOnlyList<ReadOnlyMemory<byte>> Parts
    ) : ZLinkSpotRelocationReplay(Job);

    // Ingress that the source held for an Actor moving with the Spot. That Actor's queue runs it.
    internal sealed record MemberActor(
        ZLinkRelocationQueuedJob Job,
        ZLinkAuthorityKey Participant,
        ZLinkActorHandoffFrame Frame
    ) : ZLinkSpotRelocationReplay(Job);

    /// <param name="members">
    /// The participants whose Actors this record may address. Saved work belongs to one participant
    /// (relocation flow §4.2), so the Spot's own saved work passes none.
    /// </param>
    internal sealed record Deferred(ZLinkRelocationQueuedJob Job, Exception Error) : ZLinkSpotRelocationReplay(Job);

    internal static ZLinkSpotRelocationReplay Create(ZLinkRelocationQueuedJob job, string meshName, IReadOnlyList<ZLinkRelocationParticipantEnvelope> members)
    {
        if (Environment.GetEnvironmentVariable("PUB_REVERT") == "member") members = [];
        try { return CreateNow(job, meshName, members); }
        catch (InvalidDataException error) when (Environment.GetEnvironmentVariable("PUB_REVERT") == "late") { return new Deferred(job, error); }
    }

    private static ZLinkSpotRelocationReplay CreateNow(ZLinkRelocationQueuedJob job, string meshName, IReadOnlyList<ZLinkRelocationParticipantEnvelope> members)
    {
        if (job.CanonicalPublish is { } publish && Environment.GetEnvironmentVariable("PUB_REVERT") != "publish")
            return new Publish(
                job,
                publish,
                MaterializeParts(
                    publish.ApplicationPayload,
                    ZLinkMessageKind.Publish,
                    publish.ChannelName,
                    correlationId: null,
                    publish.Topic,
                    publish.SourceSpotId
                )
            );
        var request =
            job.CanonicalRequest
            ?? throw new InvalidDataException("The relocation saved work does not target a Spot.");
        if (request.TargetsActor)
        {
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(request.TargetSpotId);
            if (
                !members.Any(member =>
                    member.AuthorityKey == key
                    && member.ObjectGeneration == request.TargetSpotGeneration
                )
            )
                throw new InvalidDataException(
                    "The relocation record targets an Actor outside its participant."
                );
            return new MemberActor(
                job,
                key,
                ZLinkCanonicalActorAcceptedJournal
                    .Decode(job.RequireFrozenRecord(), arrivalIndex: 0)
                    .Frame
            );
        }
        var sourceNodeRid = RoutingId.FromHex(request.Source.NodeRid);
        return new Route(
            job,
            new(
                sourceNodeRid,
                request.Source.NodeGeneration,
                new ZLinkServiceWireCodec.RequestSourceFence(
                    request.Source.OwnerId,
                    request.Source.OwnerLeaseGeneration,
                    sourceNodeRid,
                    request.Source.NodeGeneration
                ),
                request.SourceSpotId,
                request.ReplyRouteId != 0 ? request.ReplyRouteId : null,
                request.ReplyRouteId,
                new MeshOperationId(request.OperationHigh, request.OperationLow),
                request.TargetNodeGeneration,
                request.TargetAuthorityOwnerGeneration,
                request.TargetOwnerLeaseGeneration,
                0,
                request.Metadata,
                MaterializeParts(
                    request.ApplicationPayload,
                    request.ReplyRouteId == 0 ? ZLinkMessageKind.Command : ZLinkMessageKind.Request,
                    meshName,
                    request.ReplyRouteId == 0
                        ? null
                        : request.ReplyRouteId.ToString(
                            System.Globalization.CultureInfo.InvariantCulture
                        ),
                    topic: null,
                    request.SourceSpotId
                ),
                request.InstanceIntent
            )
        );
    }

    private static IReadOnlyList<ReadOnlyMemory<byte>> MaterializeParts(
        ZLinkCanonicalApplicationPayload application,
        ZLinkMessageKind kind,
        string channelName,
        string? correlationId,
        string? topic,
        string? sourceSpotId
    )
    {
        if (application.PacketName == ServiceWireValidator.CONSTANTS.frameworkMultipartPacketName)
        {
            if (
                application.ContentType
                    != ServiceWireValidator.CONSTANTS.frameworkMultipartContentType
                || !ZLinkApplicationPayloadEnvelopeCodec.TrySliceMultipartPayload(
                    application.Payload,
                    out var parts
                )
            )
                throw new InvalidDataException("The accepted Spot multipart payload is invalid.");
            return parts;
        }
        using var header = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                kind,
                channelName,
                application.PacketName,
                application.ContentType,
                correlationId,
                null,
                topic,
                null,
                null,
                sourceSpotId
            )
        );
        return [header.ToArray(), application.Payload];
    }
}
