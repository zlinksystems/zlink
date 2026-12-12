using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal enum DecodeError
    {
        None = 0,
        UnknownCommand,
        InvalidField,
        TruncatedField,
    }

    internal readonly record struct LivenessRecord(
        WireCommand Command,
        ulong ProbeId
    );

    internal readonly record struct ApplicationRecord(
        WireCommand Command,
        ulong Correlation,
        string? ChannelName,
        bool HasMetadata
    );

    internal readonly record struct ReplyRecord(
        ulong Correlation,
        int TerminalResult,
        uint FailureCode
    );

    internal readonly record struct StatefulRecord(
        WireCommand Command,
        ulong Correlation,
        MeshOperationId OperationId,
        string SourceSpotId,
        string TargetSpotId,
        ulong TargetSpotGeneration,
        ActorRef TargetActor,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration,
        byte MessageFollowHopCount,
        bool HasMetadata,
        ulong SourceNodeGeneration = 0,
        ServiceWireCodec.InstanceRouteV1Case0? ReadyInstanceRoute = null,
        (string ActorId, ulong Generation)? SourceActor = null,
        Pb.BoundSessionTail? BoundSession = null
    )
    {
        internal bool InstanceIntent =>
            ReadyInstanceRoute?.InstanceIntent == ServiceWireCodec.Bool8.True;
    }

    internal readonly record struct UserSpotOperationRecord(
        WireCommand Command,
        UserSpotCreateOperation Create,
        UserSpotCloseOperation Close
    );

    internal readonly record struct ActorCreateOperationRecord(ActorCreateOperation Operation);

    internal readonly record struct ActorDestroyOperationRecord(ActorDestroyOperation Operation);

    internal readonly record struct ActorJoinRequestRecord(ActorJoinRequest Request);

    internal readonly record struct AdmissionRecord(
        string MeshName,
        string SecurityIdentity,
        string AdvertisedEndpoint,
        ulong LifecycleGeneration,
        ulong DescriptorRevision,
        IReadOnlyDictionary<string, uint> Channels,
        byte RuntimeState,
        long ApplicationVersion,
        byte ObjectRole,
        uint PlacementWeight,
        uint ActiveCapacityLimit,
        uint PendingCapacityLimit,
        uint ActiveCapacityUsed,
        uint PendingCapacityUsed,
        Pb.RouteMeshAdmission? Descriptor
    );

    internal static byte[] EncodeLiveness(WireCommand command, ulong probeId)
    {
        var wire = command switch
        {
            WireCommand.LivenessProbe => new Pb.ServiceRecord
            {
                LivenessProbe = new() { ProbeId = probeId },
            },
            WireCommand.LivenessAck => new Pb.ServiceRecord
            {
                LivenessAck = new() { ProbeId = probeId },
            },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(probeId), error.Rule);
        return wire.ToByteArray();
    }

    internal static bool TryProjectLiveness(Pb.ServiceRecord wire, out LivenessRecord record)
    {
        var probeId = wire.LivenessProbe?.ProbeId ?? wire.LivenessAck?.ProbeId;
        record = probeId is { } id ? new(wire.CommandCase, id) : default;
        return probeId.HasValue;
    }

    internal static byte[] EncodeActorJoinReply(
        ulong correlation,
        RequestResult terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode,
        ActorJoinReplyCompletion? completion,
        long? payloadBytes = null
    )
    {
        var tail = new Pb.RequestSpecificTail { OtherwiseCase = new() };
        if (completion is { } join)
        {
            if (terminalResult != RequestResult.Ok)
                throw new ArgumentException("A failed reply cannot carry an Actor Join tail.", nameof(completion));

            var selected = new Pb.ActorJoinReplyTail();
            if (join.JoinResult == ActorJoinResult.Accepted && join.Spot is { } joinedSpot)
                selected.Case1 = new()
                {
                    SpotId = joinedSpot.SpotId,
                    SpotObjectGeneration = joinedSpot.SpotGeneration,
                    MembershipEpoch = join.MembershipEpoch,
                    ReceiveChunkLimitBytes = join.ReceiveChunkLimitBytes,
                };
            else if (join.JoinResult == ActorJoinResult.Rejected
                && join.MembershipEpoch == 0 && join.ReceiveChunkLimitBytes == 0)
                selected.Case2 = new()
                {
                    Spot = join.Spot is { } rejectedSpot
                        ? new() { SpotId = rejectedSpot.SpotId, SpotObjectGeneration = rejectedSpot.SpotGeneration }
                        : null,
                };
            tail.Case2 = new() { Join = selected };
        }

        var body = new Pb.Reply
        {
            Correlation = correlation,
            TerminalResult = (Pb.RequestTerminalResult)((int)terminalResult + 1),
            Tail = tail,
            PayloadDescriptor = payloadBytes.HasValue ? FrameworkMultipartDescriptor() : null,
        };
        if (failureCode != ServiceWireConstants.FrameworkErrorCode.None)
            body.FailureCode = (Pb.FrameworkErrorCode)((uint)failureCode + 1);

        var wire = new Pb.ServiceRecord { Reply = body };
        var context = new ValidatorContext
        {
            FrameCount = payloadBytes.HasValue ? 2 : 1,
            PayloadBytes = payloadBytes,
            OriginalOperationKind = (int)Pb.MeshOperationKind.ActorJoin,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentOutOfRangeException(nameof(completion),
                $"Invalid Actor Join reply at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeActorJoinReply(
        IReadOnlyList<Message> parts,
        out ReplyRecord reply,
        out ActorJoinReplyCompletion? completion,
        out DecodeError error
    )
    {
        reply = default;
        completion = null;
        error = DecodeError.TruncatedField;
        if (parts.Count == 0 || !TryDecodeServiceRecord(
            parts[0].AsReadOnlySpan(), parts.Count, out var wire, out error,
            parts.Count == 2 ? parts[1].Size : null, Pb.MeshOperationKind.ActorJoin
        ))
            return false;
        if (wire.Reply is not { } body
            || (body.PayloadDescriptor is { } descriptor && !IsFrameworkMultipartDescriptor(descriptor)))
        {
            error = DecodeError.InvalidField;
            return false;
        }

        var join = body.Tail.Case2?.Join;
        if (join?.Case1 is { } accepted)
            completion = new(
                ActorJoinResult.Accepted,
                new(accepted.SpotId, accepted.SpotObjectGeneration),
                accepted.MembershipEpoch,
                accepted.ReceiveChunkLimitBytes
            );
        else if (join?.Case2 is { } rejected)
            completion = new(
                ActorJoinResult.Rejected,
                rejected.Spot is { } spot ? new(spot.SpotId, spot.SpotObjectGeneration) : null,
                0,
                0
            );
        reply = new(
            body.Correlation,
            (int)body.TerminalResult - 1,
            body.HasFailureCode ? (uint)body.FailureCode - 1 : 0
        );
        return true;
    }

    internal static byte[] EncodeActorDestroy(ActorDestroyOperation operation)
    {
        if (string.IsNullOrEmpty(operation.Actor.MeshName) || operation.Actor.NodeRid != operation.TargetNodeRid)
            throw new ArgumentOutOfRangeException(nameof(operation));

        return EncodeControlRecord(new Pb.ServiceRecord
        {
            ActorDestroy = new()
            {
                Correlation = operation.Correlation,
                Actor = new()
                {
                    ActorId = operation.Actor.ActorId,
                    ActorObjectGeneration = operation.Actor.ObjectGeneration,
                    TargetNodeRid = ByteString.CopyFrom(operation.TargetNodeRid.ToBytes()),
                    TargetNodeGeneration = operation.TargetNodeGeneration,
                    ExpectedAuthorityOwnerGeneration = operation.AuthorityOwnerGeneration,
                    ExpectedOwnerLeaseGeneration = operation.OwnerLeaseGeneration,
                },
            },
        });
    }

    internal static ActorDestroyOperationRecord ProjectActorDestroy(Pb.ActorDestroy operation, string meshName)
    {
        var fence = operation.Actor;
        var node = RoutingId.From(fence.TargetNodeRid.Span);
        return new(new(
            operation.Correlation, new(fence.ActorId, fence.ActorObjectGeneration, meshName, node),
            node, fence.TargetNodeGeneration, fence.ExpectedAuthorityOwnerGeneration,
            fence.ExpectedOwnerLeaseGeneration
        ));
    }

    internal static byte[] EncodeActorLeft(ServiceWireCodec.ActorLeft29 value) =>
        EncodeControlRecord(new Pb.ServiceRecord
        {
            ActorLeft = new()
            {
                ActorId = value.Actor.ActorId.Value,
                ActorObjectGeneration = value.Actor.ObjectGeneration.Value,
                PreviousMembershipSpotId = value.PreviousMembership.Spot.SpotId.Value,
                PreviousMembershipSpotObjectGeneration = value.PreviousMembership.Spot.ObjectGeneration.Value,
                CurrentAuthorityOwnerGeneration = value.CurrentAuthorityOwnerGeneration.Value,
            },
        });

    internal static ServiceWireCodec.ActorLeft29 ProjectActorLeft(Pb.ActorLeft value) =>
        new(
            0, new(new(value.ActorId), new(value.ActorObjectGeneration)),
            new(new(new(value.PreviousMembershipSpotId), new(value.PreviousMembershipSpotObjectGeneration))),
            new(value.CurrentAuthorityOwnerGeneration)
        );

    internal static byte[] EncodeRouteReject(Pb.RejectReason reason) =>
        EncodeControlRecord(new Pb.ServiceRecord { Reject = new() { Reason = reason } });

    private static byte[] EncodeControlRecord(Pb.ServiceRecord wire)
    {
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentException($"Invalid control record at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static ServiceWireCodec.InstanceRouteV1Case0? CreateInstanceReadyRoute(
        ZLinkSpotHandleSnapshot snapshot,
        bool instanceIntent
    ) =>
        snapshot.SpotKind != ZLinkSpotKind.Instance
            ? null
            : new(
                ServiceWireCodec.InstanceRouteKind.Ready,
                new(snapshot.NodeRid),
                new(snapshot.NodeGeneration),
                new(snapshot.SpotId),
                new(
                    new(snapshot.Generation),
                    new(snapshot.OwnerId),
                    new(snapshot.AuthorityOwnerGeneration),
                    new(snapshot.OwnerLeaseGeneration),
                    new(snapshot.StoreVersion)
                ),
                instanceIntent ? ServiceWireCodec.Bool8.True : ServiceWireCodec.Bool8.False
            );

    internal static byte[] EncodeInstanceSpotReady(
        ServiceWireCodec.InstanceRouteV1Case0 route,
        ulong sourceNodeGeneration,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        MeshOperationId operationId,
        bool request,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    ) => EncodeInstanceSpot(
        new Pb.InstanceRouteV1
        {
            Case1 = new()
            {
                TargetNodeRid = ByteString.CopyFrom(route.TargetNodeRid.RoutingId.ToBytes()),
                TargetNodeGeneration = route.TargetNodeGeneration.Value,
                TargetSpotId = route.TargetSpotId.Value,
                Authority = new()
                {
                    ObjectGeneration = route.Authority.ObjectGeneration.Value,
                    OwnerId = route.Authority.OwnerId.Value,
                    AuthorityOwnerGeneration = route.Authority.AuthorityOwnerGeneration.Value,
                    LeaseGeneration = route.Authority.LeaseGeneration.Value,
                    StoreVersion = route.Authority.StoreVersion.Value,
                },
                InstanceIntent = route.InstanceIntent == ServiceWireCodec.Bool8.True,
            },
        },
        sourceNodeGeneration,
        sourceNodeRid,
        sourceSpotId,
        request ? operationId : default,
        request,
        request ? operationId.Low : 0,
        metadata,
        payloadBytes
    );

    internal static bool TryProjectInstanceSpotReady(
        Pb.InstanceSpot wire,
        out StatefulRecord record,
        out RoutingId sourceNodeRid
    )
    {
        record = default;
        sourceNodeRid = default;
        if (wire.Route.Case1 is not { } target)
            return false;

        var route = new ServiceWireCodec.InstanceRouteV1Case0(
            ServiceWireCodec.InstanceRouteKind.Ready,
            new(RoutingId.From(target.TargetNodeRid.Span)),
            new(target.TargetNodeGeneration),
            new(target.TargetSpotId),
            new(
                new(target.Authority.ObjectGeneration),
                new(target.Authority.OwnerId),
                new(target.Authority.AuthorityOwnerGeneration),
                new(target.Authority.LeaseGeneration),
                new(target.Authority.StoreVersion)
            ),
            target.InstanceIntent ? ServiceWireCodec.Bool8.True : ServiceWireCodec.Bool8.False
        );
        var request = wire.OperationKind == Pb.InstanceOperationKind.Request;
        sourceNodeRid = RoutingId.From(wire.SourceNodeRid.Span);
        record = new StatefulRecord(
            request ? WireCommand.SpotRequest : WireCommand.SpotSend,
            wire.ReplyRoute?.ReplyRouteId ?? 0,
            wire.Operation is { } operation ? new(operation.High, operation.Low) : default,
            wire.SourceSpotId,
            route.TargetSpotId.Value,
            route.Authority.ObjectGeneration.Value,
            default,
            route.TargetNodeRid.RoutingId,
            route.TargetNodeGeneration.Value,
            route.Authority.AuthorityOwnerGeneration.Value,
            route.Authority.LeaseGeneration.Value,
            0,
            wire.Metadata is not null,
            wire.SourceNodeGeneration,
            route
        );
        return true;
    }

    internal static StatefulRecord ProjectInstanceSpotFollow(Pb.InstanceSpotFollow follow)
    {
        var target = follow.TargetSpot;
        return new StatefulRecord(
            WireCommand.SpotSend,
            0,
            default,
            follow.SourceSpotId,
            target.SpotId,
            target.SpotObjectGeneration,
            default,
            RoutingId.From(target.TargetNodeRid.Span),
            target.TargetNodeGeneration,
            target.ExpectedAuthorityOwnerGeneration,
            target.ExpectedOwnerLeaseGeneration,
            checked((byte)follow.MessageFollowHopCount),
            follow.Metadata is not null,
            SourceNodeGeneration: follow.SourceNodeGeneration
        );
    }

    internal static byte[] EncodeInstanceSpotFollow(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        string? sourceSpotId,
        string targetSpotId,
        byte previousHop,
        Pb.MetadataFrame? metadata,
        int payloadBytes,
        ZLinkSpotMessageFollow route
    )
    {
        var body = new Pb.InstanceSpotFollow
        {
            SourceNodeGeneration = sourceNodeGeneration,
            SourceNodeRid = ByteString.CopyFrom(sourceNodeRid.ToBytes()),
            MessageFollowHopCount = (uint)previousHop + 1,
            TargetSpot = new()
            {
                SpotId = targetSpotId,
                SpotObjectGeneration = route.ObjectGeneration,
                TargetNodeRid = ByteString.CopyFrom(route.TargetNodeRid.ToBytes()),
                TargetNodeGeneration = route.TargetNodeGeneration,
                ExpectedAuthorityOwnerGeneration = route.TargetAuthorityOwnerGeneration,
                ExpectedOwnerLeaseGeneration = checked((ulong)route.TargetOwner.LeaseGeneration),
            },
            Metadata = metadata,
            PayloadDescriptor = FrameworkMultipartDescriptor(),
        };
        if (!string.IsNullOrEmpty(sourceSpotId))
            body.SourceSpotId = sourceSpotId;
        var wire = new Pb.ServiceRecord { InstanceSpotFollow = body };
        if (ServiceWireValidator.Validate(wire, new() { FrameCount = 2, PayloadBytes = payloadBytes }) is { } error)
            throw new ArgumentException($"Invalid Instance Spot Follow record at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static byte[] EncodeInstanceSpotActivation(
        InstanceSpotActivationOperation operation,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    )
    {
        var target = operation.Target;
        return EncodeInstanceSpot(
            new Pb.InstanceRouteV1
            {
                Case2 = new()
                {
                    TargetNodeRid = ByteString.CopyFrom(target.TargetNodeRid.ToBytes()),
                    TargetNodeGeneration = target.TargetNodeGeneration,
                    TargetSpotId = target.TargetSpotId,
                    TargetMeshName = target.MeshName,
                    StableType = target.StableType,
                    TargetDescriptorVersion = target.DescriptorVersion,
                    DeadlineUnixMs = operation.DeadlineUnixMs,
                },
            },
            operation.SourceNodeGeneration,
            operation.SourceNodeRid,
            operation.SourceSpotId,
            operation.OperationId,
            operation.IsRequest,
            operation.ReplyRouteId,
            metadata,
            payloadBytes
        );
    }

    private static byte[] EncodeInstanceSpot(
        Pb.InstanceRouteV1 route,
        ulong sourceNodeGeneration,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        MeshOperationId operationId,
        bool request,
        ulong replyRouteId,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    )
    {
        var body = new Pb.InstanceSpot
        {
            Route = route,
            SourceNodeGeneration = sourceNodeGeneration,
            SourceNodeRid = ByteString.CopyFrom(sourceNodeRid.ToBytes()),
            OperationKind = request ? Pb.InstanceOperationKind.Request : Pb.InstanceOperationKind.Send,
            Operation = operationId == default ? null : new() { High = operationId.High, Low = operationId.Low },
            ReplyRoute = request ? new() { ReplyRouteId = replyRouteId } : null,
            Metadata = metadata,
            PayloadDescriptor = FrameworkMultipartDescriptor(),
        };
        if (!string.IsNullOrEmpty(sourceSpotId))
            body.SourceSpotId = sourceSpotId;
        var wire = new Pb.ServiceRecord { InstanceSpot = body };
        var context = new ValidatorContext { FrameCount = 2, PayloadBytes = payloadBytes };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException($"Invalid Instance Spot record at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryProjectInstanceSpotActivation(
        Pb.InstanceSpot wire,
        out InstanceSpotActivationOperation operation
    )
    {
        operation = default!;
        if (wire.Route.Case2 is not { } route)
            return false;

        operation = new InstanceSpotActivationOperation(
            new InstanceSpotActivationTarget(
                route.TargetMeshName,
                RoutingId.From(route.TargetNodeRid.Span),
                route.TargetNodeGeneration,
                route.TargetSpotId,
                route.StableType,
                route.TargetDescriptorVersion
            ),
            RoutingId.From(wire.SourceNodeRid.Span),
            wire.SourceNodeGeneration,
            wire.SourceSpotId,
            new(wire.Operation.High, wire.Operation.Low),
            wire.OperationKind == Pb.InstanceOperationKind.Request,
            wire.ReplyRoute?.ReplyRouteId ?? 0,
            route.DeadlineUnixMs
        );
        return true;
    }

    internal static byte[] EncodeRouteAdmission(
        WireCommand command,
        AdmissionRecord descriptor
    ) => EncodeRouteAdmission(command, descriptor.Descriptor
        ?? throw new ArgumentException("A route admission descriptor is required.", nameof(descriptor)));

    internal static byte[] EncodeRouteAdmission(
        WireCommand command,
        string meshName,
        string advertisedEndpoint,
        ulong lifecycleGeneration,
        ulong descriptorRevision,
        IReadOnlyDictionary<string, uint> channels,
        byte objectRole = 0,
        byte runtimeState = 1,
        string securityIdentity = ZLinkServiceSecurityIdentity.Plaintext
    )
    {
        var descriptor = new Pb.RouteMeshAdmission
        {
            MeshName = meshName,
            SecurityIdentity = securityIdentity,
            AdvertisedEndpoint = advertisedEndpoint,
            LifecycleGeneration = lifecycleGeneration,
            DescriptorRevision = descriptorRevision,
            Channels = new(),
            Extension = new()
            {
                RuntimeState = (Pb.RuntimeState)(runtimeState + 1),
                ApplicationVersion = 0,
                SpotTypes = new(),
                StatefulCapabilities = new(),
                ProtocolCapabilities = new() { Items = { ServiceWireValidator.CONSTANTS.requiredCapability } },
                ObjectRole = (Pb.ObjectRole)(objectRole + 1),
                PlacementWeight = ZLinkSpotNodeRegistration.DefaultPlacementWeight,
                ActiveCapacityLimit = (uint)ServiceWireValidator.CONSTANTS.nodeActiveCapacityDefault,
                PendingCapacityLimit = (uint)ServiceWireValidator.CONSTANTS.nodePendingCapacityDefault,
                ActiveCapacityUsed = 0,
                PendingCapacityUsed = 0,
            },
        };
        foreach (var (name, weight) in channels.OrderBy(
            static entry => entry.Key, ZLinkMeshMetadataCodec.Utf8ByteComparer))
        {
            descriptor.Channels.Items.Add(new Pb.ChannelEntry { ChannelName = name, Weight = weight });
        }
        return EncodeRouteAdmission(command, descriptor);
    }

    private static byte[] EncodeRouteAdmission(
        WireCommand command,
        Pb.RouteMeshAdmission descriptor
    )
    {
        var admission = new Pb.ServiceAdmission { Case1 = new() { RouteMesh = descriptor } };
        var wire = command switch
        {
            WireCommand.Hello => new Pb.ServiceRecord
            {
                Hello = new() { WireMajor = ServiceWireValidator.CONSTANTS.wireMajor, Admission = admission },
            },
            WireCommand.Admit => new Pb.ServiceRecord { Admit = new() { Admission = admission } },
            WireCommand.Update => new Pb.ServiceRecord { Update = new() { Admission = admission } },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentException($"Invalid RouteMesh admission at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeRouteAdmission(
        ReadOnlySpan<byte> bytes,
        out WireCommand command,
        out AdmissionRecord admission,
        out DecodeError error
    )
    {
        command = default;
        admission = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        command = wire.CommandCase;
        if (TryProjectRouteAdmission(wire, out admission))
            return true;
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static bool TryProjectRouteAdmission(Pb.ServiceRecord wire, out AdmissionRecord admission)
    {
        admission = default;
        var descriptor = (wire.Hello?.Admission ?? wire.Admit?.Admission ?? wire.Update?.Admission)
            ?.Case1?.RouteMesh;
        if (descriptor is null)
            return false;

        var extension = descriptor.Extension;
        admission = new AdmissionRecord(
            descriptor.MeshName,
            descriptor.SecurityIdentity,
            ZLinkEndpointNotation.Normalize(descriptor.AdvertisedEndpoint),
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor.Channels.Items.ToDictionary(
                static channel => channel.ChannelName,
                static channel => channel.Weight,
                StringComparer.Ordinal
            ),
            checked((byte)(extension.RuntimeState - Pb.RuntimeState.Preparing)),
            extension.ApplicationVersion,
            checked((byte)(extension.ObjectRole - Pb.ObjectRole.None)),
            extension.PlacementWeight,
            extension.ActiveCapacityLimit,
            extension.PendingCapacityLimit,
            extension.ActiveCapacityUsed,
            extension.PendingCapacityUsed,
            descriptor
        );
        return true;
    }

    [ThreadStatic]
    private static ApplicationReplyWriter? _applicationReplyWriter;

    internal static byte[] EncodeInstanceSpotReply(
        ulong correlation,
        RequestResult terminal,
        uint failureCode,
        long? payloadBytes,
        Pb.MeshOperationKind operationKind = Pb.MeshOperationKind.InstanceSpotRequest,
        Pb.RequestSpecificTail? tail = null
    ) => (_applicationReplyWriter ??= new()).Write(
        correlation, (Pb.RequestTerminalResult)((int)terminal + 1),
        failureCode == 0 ? null : (Pb.FrameworkErrorCode)(failureCode + 1),
        payloadBytes, operationKind, tail, WriteServiceHeadBytes
    );

    internal static Message EncodeNativeApplicationReply(ulong correlation, long? payloadBytes) =>
        (_applicationReplyWriter ??= new()).Write(
            correlation, Pb.RequestTerminalResult.Ok, null, payloadBytes, Pb.MeshOperationKind.NodeRequest,
            null, WriteNativeServiceHead
        );

    private sealed class ApplicationReplyWriter
    {
        private readonly Pb.ServiceRecord _wire = new() { Reply = new() };
        private readonly Pb.RequestSpecificTail _ordinaryTail = new() { OtherwiseCase = new() };
        private readonly Pb.PayloadDescriptor _descriptor = FrameworkMultipartDescriptor();

        internal T Write<T>(
            ulong correlation, Pb.RequestTerminalResult terminal, Pb.FrameworkErrorCode? failureCode,
            long? payloadBytes, Pb.MeshOperationKind operationKind, Pb.RequestSpecificTail? tail,
            Func<Pb.ServiceRecord, T> write
        )
        {
            var reply = _wire.Reply;
            reply.Correlation = correlation;
            reply.TerminalResult = terminal;
            if (failureCode is { } code)
                reply.FailureCode = code;
            else
                reply.ClearFailureCode();
            reply.Tail = tail ?? _ordinaryTail;
            reply.PayloadDescriptor = payloadBytes.HasValue ? _descriptor : null;
            try
            {
                var context = new ValidatorContext
                {
                    FrameCount = payloadBytes.HasValue ? 2 : 1,
                    PayloadBytes = payloadBytes,
                    OriginalOperationKind = (int)operationKind,
                };
                if (ServiceWireValidator.Validate(_wire, context) is { } error)
                    throw new ArgumentException($"Invalid application reply at {error.Field} ({error.Rule}).");
                return write(_wire);
            }
            finally
            {
                reply.Tail = null;
            }
        }
    }

    internal static bool TryDecodeInstanceSpotReply(
        IReadOnlyList<Message> parts,
        out ReplyRecord reply,
        Pb.MeshOperationKind operationKind = Pb.MeshOperationKind.InstanceSpotRequest
    )
    {
        reply = default;
        if (parts.Count == 0 || !TryDecodeServiceRecord(
            parts[0].AsReadOnlySpan(), parts.Count, out var wire, out _,
            parts.Count == 2 ? parts[1].Size : null,
            originalOperationKind: operationKind)
            || wire.Reply is not { Tail.OtherwiseCase: not null } body
            || (body.PayloadDescriptor is { } descriptor && !IsFrameworkMultipartDescriptor(descriptor)))
            return false;

        reply = new ReplyRecord(
            body.Correlation,
            (int)body.TerminalResult - 1,
            body.HasFailureCode ? (uint)body.FailureCode - 1 : 0
        );
        return true;
    }

    internal static Pb.PayloadDescriptor FrameworkMultipartDescriptor() => new()
    {
        PacketName = ServiceWireValidator.CONSTANTS.frameworkMultipartPacketName,
        ContentType = ServiceWireValidator.CONSTANTS.frameworkMultipartContentType,
    };

    internal static bool IsFrameworkMultipartDescriptor(Pb.PayloadDescriptor descriptor) =>
        descriptor.PacketName == ServiceWireValidator.CONSTANTS.frameworkMultipartPacketName
        && descriptor.ContentType == ServiceWireValidator.CONSTANTS.frameworkMultipartContentType;

    private static readonly MessageParser<Pb.ServiceRecord> DiscardingUnknownFieldsParser =
        Pb.ServiceRecord.Parser.WithDiscardUnknownFields(true);

    [ThreadStatic]
    private static Pb.ServiceRecord? _decodeScratch;

    internal static Pb.ServiceRecord TakeDecodeScratch()
    {
        var scratch = _decodeScratch;
        _decodeScratch = null;
        return scratch ?? new();
    }

    internal static void ReturnDecodeScratch(Pb.ServiceRecord scratch)
    {
        scratch.Clear();
        _decodeScratch = scratch;
    }

    internal static bool TryDecodeServiceRecord(
        ReadOnlySpan<byte> head,
        int frameCount,
        out Pb.ServiceRecord wire,
        out DecodeError error,
        long? payloadBytes = null,
        Pb.MeshOperationKind? originalOperationKind = null,
        bool discardUnknownFields = false,
        Pb.ServiceRecord? scratch = null
    )
    {
        try
        {
            if (discardUnknownFields)
                wire = DiscardingUnknownFieldsParser.ParseFrom(head);
            else
            {
                wire = scratch ?? new();
                wire.MergeFrom(head);
            }
        }
        catch (InvalidProtocolBufferException)
        {
            wire = null!;
            error = DecodeError.TruncatedField;
            return false;
        }

        var context = new ValidatorContext
        {
            FrameCount = frameCount,
            PayloadBytes = payloadBytes,
            OriginalOperationKind = (int?)originalOperationKind,
        };
        error = ServiceWireValidator.Validate(wire, context) is null
            ? DecodeError.None
            : DecodeError.InvalidField;
        return error == DecodeError.None;
    }
}
