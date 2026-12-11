using System.Buffers.Binary;
using System.Text;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal enum DecodeError
    {
        None = 0,
        InvalidMagic,
        UnsupportedVersion,
        UnknownCommand,
        ForbiddenFlag,
        InvalidField,
        TruncatedField,
        TrailingByte,
    }

    internal readonly record struct LivenessRecord(
        ServiceWireConstants.Command Command,
        ulong ProbeId
    );

    internal readonly record struct ApplicationRecord(
        ServiceWireConstants.Command Command,
        ulong Correlation,
        string? ChannelName,
        bool HasMetadata
    );

    internal readonly record struct ReplyRecord(
        ulong Correlation,
        int TerminalResult,
        uint FailureCode,
        byte[] Tail
    );

    internal readonly record struct StatefulRecord(
        ServiceWireConstants.Command Command,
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
        ServiceWireConstants.Command Command,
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

    internal static byte[] EncodeLiveness(ServiceWireConstants.Command command, ulong probeId)
    {
        var wire = command switch
        {
            ServiceWireConstants.Command.LivenessProbe => new Pb.ServiceRecord
            {
                LivenessProbe = new() { ProbeId = probeId },
            },
            ServiceWireConstants.Command.LivenessAck => new Pb.ServiceRecord
            {
                LivenessAck = new() { ProbeId = probeId },
            },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(probeId), error.Rule);
        return wire.ToByteArray();
    }

    internal static bool TryDecodeLiveness(
        ReadOnlySpan<byte> bytes, out LivenessRecord record, out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (TryProjectLiveness(wire, out record))
            return true;
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static bool TryProjectLiveness(Pb.ServiceRecord wire, out LivenessRecord record)
    {
        var probeId = wire.LivenessProbe?.ProbeId ?? wire.LivenessAck?.ProbeId;
        record = probeId is { } id ? new((ServiceWireConstants.Command)wire.CommandCase, id) : default;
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
            body.HasFailureCode ? (uint)body.FailureCode - 1 : 0,
            []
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

    internal static bool TryDecodeActorDestroy(
        ReadOnlySpan<byte> bytes, string meshName, out ActorDestroyOperationRecord record, out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.ActorDestroy is not { } operation)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectActorDestroy(operation, meshName);
        return true;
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
        ReadOnlyMemory<byte> metadata,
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
            request ? ServiceWireConstants.Command.SpotRequest : ServiceWireConstants.Command.SpotSend,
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
            ServiceWireConstants.Command.SpotSend,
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
        ReadOnlyMemory<byte> metadata,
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
            Metadata = ZLinkInstanceActivationRecoveryCodec.ToWireMetadata(metadata),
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
        ReadOnlyMemory<byte> metadata,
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
        ReadOnlyMemory<byte> metadata,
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
            Metadata = ZLinkInstanceActivationRecoveryCodec.ToWireMetadata(metadata),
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
        ServiceWireConstants.Command command,
        AdmissionRecord descriptor
    ) => EncodeRouteAdmission(command, descriptor.Descriptor
        ?? throw new ArgumentException("A route admission descriptor is required.", nameof(descriptor)));

    internal static byte[] EncodeRouteAdmission(
        ServiceWireConstants.Command command,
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
                ActiveCapacityLimit = (uint)ServiceWireConstants.NodeActiveCapacityDefault,
                PendingCapacityLimit = (uint)ServiceWireConstants.NodePendingCapacityDefault,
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
        ServiceWireConstants.Command command,
        Pb.RouteMeshAdmission descriptor
    )
    {
        var admission = new Pb.ServiceAdmission { Case1 = new() { RouteMesh = descriptor } };
        var wire = command switch
        {
            ServiceWireConstants.Command.Hello => new Pb.ServiceRecord
            {
                Hello = new() { WireMajor = ServiceWireValidator.CONSTANTS.wireMajor, Admission = admission },
            },
            ServiceWireConstants.Command.Admit => new Pb.ServiceRecord { Admit = new() { Admission = admission } },
            ServiceWireConstants.Command.Update => new Pb.ServiceRecord { Update = new() { Admission = admission } },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentException($"Invalid RouteMesh admission at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeRouteAdmission(
        ReadOnlySpan<byte> bytes,
        out ServiceWireConstants.Command command,
        out AdmissionRecord admission,
        out DecodeError error
    )
    {
        command = default;
        admission = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        command = (ServiceWireConstants.Command)wire.CommandCase;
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

    internal static byte[] EncodeInstanceSpotReply(
        ulong correlation,
        RequestResult terminal,
        uint failureCode,
        long? payloadBytes,
        Pb.MeshOperationKind operationKind = Pb.MeshOperationKind.InstanceSpotRequest,
        Pb.RequestSpecificTail? tail = null
    )
    {
        var reply = new Pb.Reply
        {
            Correlation = correlation,
            TerminalResult = (Pb.RequestTerminalResult)((int)terminal + 1),
            Tail = tail ?? new() { OtherwiseCase = new() },
            PayloadDescriptor = payloadBytes.HasValue ? FrameworkMultipartDescriptor() : null,
        };
        if (failureCode != 0)
            reply.FailureCode = (Pb.FrameworkErrorCode)(failureCode + 1);
        var wire = new Pb.ServiceRecord { Reply = reply };
        var context = new ValidatorContext
        {
            FrameCount = payloadBytes.HasValue ? 2 : 1,
            PayloadBytes = payloadBytes,
            OriginalOperationKind = (int)operationKind,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException($"Invalid application reply at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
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
            body.HasFailureCode ? (uint)body.FailureCode - 1 : 0,
            []
        );
        return true;
    }

    private static Pb.PayloadDescriptor FrameworkMultipartDescriptor() => new()
    {
        PacketName = ServiceWireConstants.FrameworkMultipartPacketName,
        ContentType = ServiceWireConstants.FrameworkMultipartContentType,
    };

    internal static bool IsFrameworkMultipartDescriptor(Pb.PayloadDescriptor descriptor) =>
        descriptor.PacketName == ServiceWireConstants.FrameworkMultipartPacketName
        && descriptor.ContentType == ServiceWireConstants.FrameworkMultipartContentType;

    internal static bool TryDecodeServiceRecord(
        ReadOnlySpan<byte> head,
        int frameCount,
        out Pb.ServiceRecord wire,
        out DecodeError error,
        long? payloadBytes = null,
        Pb.MeshOperationKind? originalOperationKind = null
    )
    {
        try
        {
            wire = Pb.ServiceRecord.Parser.ParseFrom(head);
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

    internal static byte[] EncodeText(string value)
    {
        var bytes = new byte[TextLength(value)];
        WriteText(bytes, value);
        return bytes;
    }

    private static int TextLength(string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(value);
        if (value.Contains('\0'))
            throw new ArgumentException("Text must not contain NUL.", nameof(value));
        var count = StrictUtf8.GetByteCount(value);
        if (count is 0 or > byte.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        return count + 1;
    }

    private static void WriteText(Span<byte> bytes, string value)
    {
        bytes[0] = checked((byte)(bytes.Length - 1));
        StrictUtf8.GetBytes(value, bytes[1..]);
    }

    private static void WriteOperationId(WireWriter writer, MeshOperationId operationId)
    {
        writer.U64(operationId.High);
        writer.U64(operationId.Low);
    }

    private static bool TryReadOperationId(ref WireReader reader, out MeshOperationId operationId)
    {
        operationId = default;
        if (!reader.TryU64(out var high) || !reader.TryU64(out var low) || (high == 0 && low == 0))
            return false;
        operationId = new MeshOperationId(high, low);
        return true;
    }

    private sealed class WireWriter
    {
        private readonly List<byte> _bytes = new();
        internal int Count => _bytes.Count;

        internal void U8(byte value) => _bytes.Add(value);

        internal void U16(ushort value)
        {
            _bytes.Add((byte)(value >> 8));
            _bytes.Add((byte)value);
        }

        internal void U32(uint value)
        {
            _bytes.Add((byte)(value >> 24));
            _bytes.Add((byte)(value >> 16));
            _bytes.Add((byte)(value >> 8));
            _bytes.Add((byte)value);
        }

        internal void U64(ulong value)
        {
            U32((uint)(value >> 32));
            U32((uint)value);
        }

        internal void Text8(string value) => Bytes(EncodeText(value));

        internal void Rid(RoutingId value)
        {
            if (value.IsEmpty)
                throw new ArgumentException("Routing id is required.", nameof(value));
            U8(checked((byte)value.Size));
            Bytes(value.ToBytes());
        }

        internal void Text16(string value, bool requireNonEmpty)
        {
            ArgumentNullException.ThrowIfNull(value);
            if (requireNonEmpty)
                ArgumentException.ThrowIfNullOrEmpty(value);
            if (value.Contains('\0'))
                throw new ArgumentException("Text must not contain NUL.", nameof(value));
            var encoded = Encoding.UTF8.GetBytes(value);
            if (encoded.Length > ushort.MaxValue)
                throw new ArgumentOutOfRangeException(nameof(value));
            U16((ushort)encoded.Length);
            Bytes(encoded);
        }

        internal void Bytes(ReadOnlySpan<byte> value) => _bytes.AddRange(value);

        internal byte[] ToArray() => _bytes.ToArray();

        internal void CopyTo(Span<byte> destination) =>
            System.Runtime.InteropServices.CollectionsMarshal.AsSpan(_bytes).CopyTo(destination);
    }

    private ref struct WireReader
    {
        private ReadOnlySpan<byte> _bytes;
        private int _offset;

        internal WireReader(ReadOnlySpan<byte> bytes)
        {
            _bytes = bytes;
            _offset = 0;
            Truncated = false;
        }

        internal int Remaining => _bytes.Length - _offset;
        internal bool Truncated { get; private set; }

        internal void MarkTruncated() => Truncated = true;

        internal bool TryU8(out byte value)
        {
            if (Remaining < 1)
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = _bytes[_offset++];
            return true;
        }

        internal bool TryU16(out ushort value)
        {
            if (Remaining < sizeof(ushort))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt16BigEndian(_bytes[_offset..]);
            _offset += sizeof(ushort);
            return true;
        }

        internal bool TryU32(out uint value)
        {
            if (Remaining < sizeof(uint))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt32BigEndian(_bytes[_offset..]);
            _offset += sizeof(uint);
            return true;
        }

        internal bool TryU64(out ulong value)
        {
            if (Remaining < sizeof(ulong))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt64BigEndian(_bytes[_offset..]);
            _offset += sizeof(ulong);
            return true;
        }

        internal bool TrySlice(int length, out ReadOnlySpan<byte> value)
        {
            if (length < 0 || Remaining < length)
            {
                Truncated = true;
                value = default;
                return false;
            }
            value = _bytes.Slice(_offset, length);
            _offset += length;
            return true;
        }

        internal bool TryText8(out string value)
        {
            if (!TryU8(out var length) || length == 0)
            {
                value = string.Empty;
                return false;
            }
            return TryUtf8(length, out value);
        }

        internal bool TryOptionalText8(out string? value)
        {
            if (!TryU8(out var length))
            {
                value = null;
                return false;
            }
            if (length == 0)
            {
                value = null;
                return true;
            }
            if (!TryUtf8(length, out var decoded))
            {
                value = null;
                return false;
            }
            value = decoded;
            return true;
        }

        internal bool TryRid(out RoutingId value)
        {
            if (!TryU8(out var length) || length == 0 || !TrySlice(length, out var encoded))
            {
                value = default;
                return false;
            }
            value = RoutingId.From(encoded);
            return true;
        }

        internal bool TryText16(out string value, bool requireNonEmpty)
        {
            if (!TryU16(out var length) || (requireNonEmpty && length == 0))
            {
                value = string.Empty;
                return false;
            }
            return TryUtf8(length, out value);
        }

        private bool TryUtf8(int length, out string value)
        {
            if (!TrySlice(length, out var encoded) || encoded.IndexOf((byte)0) >= 0)
            {
                value = string.Empty;
                return false;
            }
            try
            {
                value = StrictUtf8.GetString(encoded);
                return true;
            }
            catch (DecoderFallbackException)
            {
                value = string.Empty;
                return false;
            }
        }
    }
}
