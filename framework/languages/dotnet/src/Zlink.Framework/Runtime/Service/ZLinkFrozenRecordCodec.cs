using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Replay = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

namespace Zlink.Framework.Runtime.Service;

// Projects the relocation replay journal onto the shared protobuf record and its raw payload.
internal static class ZLinkFrozenRecordCodec
{
    internal static (Pb.FrozenRecord Record, ReadOnlyMemory<byte>? Payload) Encode(
        ReadOnlySpan<byte> encoded
    ) =>
        Encode(
            Replay.DecodeFrozenRecord(
                encoded.ToArray(),
                ZLinkRelocationEnvelopeCodec.FrozenWireContext(encoded.Length)
            )
        );

    internal static (Pb.FrozenRecord Record, ReadOnlyMemory<byte>? Payload) Encode(
        Replay.FrozenRecord replay
    )
    {
        ReadOnlyMemory<byte>? payload = null;
        Pb.PayloadDescriptor Describe(Replay.ApplicationPayloadEnvelopeV1 application)
        {
            payload = application.Payload.Value;
            return new()
            {
                PacketName = application.PacketName.Value,
                ContentType = application.ContentType.Value,
            };
        }

        var record = new Pb.FrozenRecord
        {
            Source = ToWire(
                replay.Source,
                replay.Body is Replay.FrozenRecordBodyCase4 or Replay.FrozenRecordBodyCase5
            ),
            ReplyRoute = ToWire(replay.ReplyRoute),
            Body = replay.Body switch
            {
                Replay.FrozenRecordBodyCase0 body => new()
                {
                    Case1 = new() { PayloadDescriptor = Describe(body.Payload) },
                },
                Replay.FrozenRecordBodyCase1 body => new()
                {
                    Case2 = new() { PayloadDescriptor = Describe(body.Payload) },
                },
                Replay.FrozenRecordBodyCase2 body => new()
                {
                    Case3 = new()
                    {
                        ChannelName = body.ChannelName.Value,
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase3 body => new()
                {
                    Case4 = new()
                    {
                        ChannelName = body.ChannelName.Value,
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase4 body => new()
                {
                    Case5 = new()
                    {
                        TargetSpot = ToWire(body.TargetSpot, textualRid: true),
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase5 body => new()
                {
                    Case6 = new()
                    {
                        TargetSpot = ToWire(body.TargetSpot, textualRid: true),
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase6 body => new()
                {
                    Case7 = new()
                    {
                        ChannelName = body.ChannelName.Value,
                        Topic = body.Topic.Value,
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase7 body => new()
                {
                    Case8 = new() { Control = ToWire(body.Control) },
                },
                Replay.FrozenRecordBodyCase8 body => new()
                {
                    Case9 = new()
                    {
                        TargetActor = ToWire(body.TargetActor),
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase9 body => new()
                {
                    Case10 = new()
                    {
                        TargetActor = ToWire(body.TargetActor),
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                Replay.FrozenRecordBodyCase10 body => new()
                {
                    Case11 = ToWire(
                        body,
                        body.Payload is { } application ? Describe(application) : null
                    ),
                },
                Replay.FrozenRecordBodyCase11 body => new()
                {
                    Case12 = new() { Destination = ToWire(body.Destination) },
                },
                Replay.FrozenRecordBodyCase12 body => new()
                {
                    Case13 = new() { Control = ToWire(body.Control) },
                },
                Replay.FrozenRecordBodyCase13 body => new()
                {
                    Case14 = new()
                    {
                        Route = ToWire(body.Route),
                        SourceNodeGeneration = body.SourceNodeGeneration.Value,
                        OperationKind = (Pb.InstanceOperationKind)((int)body.OperationKind + 1),
                        PayloadDescriptor = Describe(body.Payload),
                    },
                },
                _ => throw new InvalidDataException("The replay record body is invalid."),
            },
        };
        if (replay.Metadata is { } metadata)
        {
            record.Metadata = new();
            record.Metadata.Items.AddRange(
                metadata.Entries.Select(static entry => new Pb.MetadataEntry
                {
                    Key = entry.Key.Value,
                    Value = entry.Value.Value,
                })
            );
        }
        if (replay.OperationKind != Replay.MeshOperationKind.None)
            record.OperationKind = (Pb.MeshOperationKind)((int)replay.OperationKind + 1);
        if ((replay.OperationId.High.Value | replay.OperationId.Low.Value) != 0)
        {
            record.OperationId = new()
            {
                High = replay.OperationId.High.Value,
                Low = replay.OperationId.Low.Value,
            };
        }
        return (record, payload);
    }

    internal static byte[] EncodeReplay(Pb.FrozenRecord record, ReadOnlySpan<byte> payload) =>
        EncodeReplay(Decode(record, payload));

    internal static byte[] EncodeReplay(Replay.FrozenRecord record) =>
        Replay.EncodeFrozenRecord(
            record,
            ZLinkRelocationEnvelopeCodec.FrozenWireContext(int.MaxValue)
        );

    internal static Replay.FrozenRecord Decode(Pb.FrozenRecord record, ReadOnlySpan<byte> payload)
    {
        var bytes = payload.ToArray();
        Replay.ApplicationPayloadEnvelopeV1 Application(Pb.PayloadDescriptor descriptor) =>
            new(new(descriptor.PacketName), new(descriptor.ContentType), new(bytes));

        Replay.FrozenRecordBody body = record.Body switch
        {
            { Case1: { } value } => new Replay.FrozenRecordBodyCase0(
                Application(value.PayloadDescriptor)
            ),
            { Case2: { } value } => new Replay.FrozenRecordBodyCase1(
                Application(value.PayloadDescriptor)
            ),
            { Case3: { } value } => new Replay.FrozenRecordBodyCase2(
                new(value.ChannelName),
                Application(value.PayloadDescriptor)
            ),
            { Case4: { } value } => new Replay.FrozenRecordBodyCase3(
                new(value.ChannelName),
                Application(value.PayloadDescriptor)
            ),
            { Case5: { } value } => new Replay.FrozenRecordBodyCase4(
                FromWire(value.TargetSpot, textualRid: true),
                Application(value.PayloadDescriptor)
            ),
            { Case6: { } value } => new Replay.FrozenRecordBodyCase5(
                FromWire(value.TargetSpot, textualRid: true),
                Application(value.PayloadDescriptor)
            ),
            { Case7: { } value } => new Replay.FrozenRecordBodyCase6(
                new(value.ChannelName),
                new(value.Topic),
                Application(value.PayloadDescriptor)
            ),
            { Case8: { } value } => new Replay.FrozenRecordBodyCase7(FromWire(value.Control)),
            { Case9: { } value } => new Replay.FrozenRecordBodyCase8(
                FromWire(value.TargetActor),
                Application(value.PayloadDescriptor)
            ),
            { Case10: { } value } => new Replay.FrozenRecordBodyCase9(
                FromWire(value.TargetActor),
                Application(value.PayloadDescriptor)
            ),
            { Case11: { } value } => new Replay.FrozenRecordBodyCase10(
                (Replay.RequestTerminalResult)((int)value.TerminalResult - 1),
                FromWireFailure(value.HasFailureCode, value.FailureCode),
                value.PayloadDescriptor is null ? Replay.Bool8.False : Replay.Bool8.True,
                value.PayloadDescriptor is { } descriptor ? Application(descriptor) : null
            ),
            { Case12: { } value } => new Replay.FrozenRecordBodyCase11(FromWire(value.Destination)),
            { Case13: { } value } => new Replay.FrozenRecordBodyCase12(FromWire(value.Control)),
            { Case14: { } value } => new Replay.FrozenRecordBodyCase13(
                FromWire(value.Route),
                new(value.SourceNodeGeneration),
                (Replay.InstanceOperationKind)((int)value.OperationKind - 1),
                Application(value.PayloadDescriptor)
            ),
            _ => throw new InvalidDataException("The frozen record body has no replay projection."),
        };
        return new(
            (Replay.MeshRecordKind)record.Body.SelectedCaseCase,
            FromWire(record.Source, record.Body.Case5 is not null || record.Body.Case6 is not null),
            record.Metadata is null ? Replay.Bool8.False : Replay.Bool8.True,
            record.Metadata is { } metadata
                ? new(
                    metadata
                        .Items.Select(static item => new Replay.MetadataEntry(
                            new(item.Key),
                            new(item.Value)
                        ))
                        .ToArray()
                )
                : null,
            new(new(record.OperationId?.High ?? 0), new(record.OperationId?.Low ?? 0)),
            record.HasOperationKind
                ? (Replay.MeshOperationKind)((int)record.OperationKind - 1)
                : Replay.MeshOperationKind.None,
            FromWire(record.ReplyRoute),
            body
        );
    }

    private static ByteString Rid(Replay.Rid value) => ByteString.CopyFrom(value.Value);

    private static Replay.Rid Rid(ByteString value) => new(RoutingId.From(value.Span));

    // Ordinary Spot replay uses textual RID fields. Transport and the v2 stream carry the RID bytes.
    private static ByteString WireRid(Replay.Rid value, bool textual) =>
        textual
            ? ByteString.CopyFrom(
                RoutingId.FromHex(System.Text.Encoding.ASCII.GetString(value.Value)).ToBytes()
            )
            : Rid(value);

    private static Replay.Rid ReplayRid(ByteString value, bool textual) =>
        textual ? new(RoutingId.From(RoutingId.From(value.Span).ToHex())) : Rid(value);

    private static Pb.FrozenSourceIdentity ToWire(
        Replay.FrozenSourceIdentity source,
        bool textualRid
    ) =>
        source switch
        {
            Replay.FrozenSourceIdentityCase0 value => new()
            {
                Case1 = new()
                {
                    SourceNodeRid = WireRid(value.SourceNodeRid, textualRid),
                    SourceNodeGeneration = value.SourceNodeGeneration.Value,
                    SourceOwnerId = value.SourceOwnerId.Value,
                    SourceOwnerLeaseGeneration = value.SourceOwnerLeaseGeneration.Value,
                },
            },
            Replay.FrozenSourceIdentityCase1 value => new()
            {
                Case2 = new()
                {
                    SourceNodeRid = WireRid(value.SourceNodeRid, textualRid),
                    SourceNodeGeneration = value.SourceNodeGeneration.Value,
                    SourceOwnerId = value.SourceOwnerId.Value,
                    SourceOwnerLeaseGeneration = value.SourceOwnerLeaseGeneration.Value,
                    SourceSpotId = value.SourceSpotId.Value,
                },
            },
            Replay.FrozenSourceIdentityCase2 value => new()
            {
                Case3 = new()
                {
                    SourceNodeRid = WireRid(value.SourceNodeRid, textualRid),
                    SourceNodeGeneration = value.SourceNodeGeneration.Value,
                    SourceOwnerId = value.SourceOwnerId.Value,
                    SourceOwnerLeaseGeneration = value.SourceOwnerLeaseGeneration.Value,
                    SourceActorId = value.SourceActor.ActorId.Value,
                    SourceActorObjectGeneration = value.SourceActor.ObjectGeneration.Value,
                },
            },
            Replay.FrozenSourceIdentityCase3 value => new()
            {
                Case4 = new()
                {
                    SourceNodeRid = WireRid(value.SourceNodeRid, textualRid),
                    SourceNodeGeneration = value.SourceNodeGeneration.Value,
                    SourceOwnerId = value.SourceOwnerId.Value,
                    SourceOwnerLeaseGeneration = value.SourceOwnerLeaseGeneration.Value,
                    SourceActorId = value.SourceActor.ActorId.Value,
                    SourceActorObjectGeneration = value.SourceActor.ObjectGeneration.Value,
                    SourceSessionRid = Rid(value.SourceSessionRid),
                    SourceBindingGeneration = value.SourceBindingGeneration.Value,
                    SourceSessionSequence = value.SourceSessionSequence.Value,
                },
            },
            _ => throw new InvalidDataException("The replay source identity is invalid."),
        };

    private static Replay.FrozenSourceIdentity FromWire(
        Pb.FrozenSourceIdentity source,
        bool textualRid
    ) =>
        source switch
        {
            { Case1: { } value } => new Replay.FrozenSourceIdentityCase0(
                Replay.FrozenSourceKind.Node,
                ReplayRid(value.SourceNodeRid, textualRid),
                new(value.SourceNodeGeneration),
                new(value.SourceOwnerId),
                new(value.SourceOwnerLeaseGeneration)
            ),
            { Case2: { } value } => new Replay.FrozenSourceIdentityCase1(
                Replay.FrozenSourceKind.Spot,
                ReplayRid(value.SourceNodeRid, textualRid),
                new(value.SourceNodeGeneration),
                new(value.SourceOwnerId),
                new(value.SourceOwnerLeaseGeneration),
                new(value.SourceSpotId)
            ),
            { Case3: { } value } => new Replay.FrozenSourceIdentityCase2(
                Replay.FrozenSourceKind.Actor,
                ReplayRid(value.SourceNodeRid, textualRid),
                new(value.SourceNodeGeneration),
                new(value.SourceOwnerId),
                new(value.SourceOwnerLeaseGeneration),
                new(new(value.SourceActorId), new(value.SourceActorObjectGeneration))
            ),
            { Case4: { } value } => new Replay.FrozenSourceIdentityCase3(
                Replay.FrozenSourceKind.BoundSession,
                ReplayRid(value.SourceNodeRid, textualRid),
                new(value.SourceNodeGeneration),
                new(value.SourceOwnerId),
                new(value.SourceOwnerLeaseGeneration),
                new(new(value.SourceActorId), new(value.SourceActorObjectGeneration)),
                Rid(value.SourceSessionRid),
                new(value.SourceBindingGeneration),
                new(value.SourceSessionSequence)
            ),
            _ => throw new InvalidDataException("The frozen source identity is invalid."),
        };

    private static Pb.FrozenReplyRoute? ToWire(Replay.FrozenReplyRoute route) =>
        route switch
        {
            Replay.FrozenReplyRouteCase0 value => new()
            {
                Case1 = new() { ReplyRouteId = value.ReplyRouteId.Value },
            },
            Replay.FrozenReplyRouteCase1 value => new()
            {
                Case2 = new() { ReplyRouteId = value.ReplyRouteId.Value },
            },
            Replay.FrozenReplyRouteCase2 value => new()
            {
                Case3 = new() { ReplyRouteId = value.ReplyRouteId.Value },
            },
            Replay.FrozenReplyRouteCase3 value => new()
            {
                Case4 = new() { ReplyRouteId = value.ReplyRouteId.Value },
            },
            Replay.FrozenReplyRouteCase4 value => new()
            {
                Case5 = new() { ReplyRouteId = value.ReplyRouteId.Value },
            },
            Replay.FrozenReplyRouteOtherwise => null,
            _ => throw new InvalidDataException("The replay reply route is invalid."),
        };

    private static Replay.FrozenReplyRoute FromWire(Pb.FrozenReplyRoute? route) =>
        route switch
        {
            { Case1: { } value } => new Replay.FrozenReplyRouteCase0(new(value.ReplyRouteId)),
            { Case2: { } value } => new Replay.FrozenReplyRouteCase1(new(value.ReplyRouteId)),
            { Case3: { } value } => new Replay.FrozenReplyRouteCase2(new(value.ReplyRouteId)),
            { Case4: { } value } => new Replay.FrozenReplyRouteCase3(new(value.ReplyRouteId)),
            { Case5: { } value } => new Replay.FrozenReplyRouteCase4(new(value.ReplyRouteId)),
            null => new Replay.FrozenReplyRouteOtherwise(),
            _ => throw new InvalidDataException("The frozen reply route is invalid."),
        };

    private static Pb.SpotRouteFence ToWire(Replay.SpotRouteFence value, bool textualRid = false) =>
        new()
        {
            SpotId = value.Spot.SpotId.Value,
            SpotObjectGeneration = value.Spot.ObjectGeneration.Value,
            TargetNodeRid = WireRid(value.TargetNodeRid, textualRid),
            TargetNodeGeneration = value.TargetNodeGeneration.Value,
            ExpectedAuthorityOwnerGeneration = value.ExpectedAuthorityOwnerGeneration.Value,
            ExpectedOwnerLeaseGeneration = value.ExpectedOwnerLeaseGeneration.Value,
        };

    private static Replay.SpotRouteFence FromWire(
        Pb.SpotRouteFence value,
        bool textualRid = false
    ) =>
        new(
            new(new(value.SpotId), new(value.SpotObjectGeneration)),
            ReplayRid(value.TargetNodeRid, textualRid),
            new(value.TargetNodeGeneration),
            new(value.ExpectedAuthorityOwnerGeneration),
            new(value.ExpectedOwnerLeaseGeneration)
        );

    private static Pb.ActorRouteFence ToWire(Replay.ActorRouteFence value) =>
        new()
        {
            ActorId = value.Actor.ActorId.Value,
            ActorObjectGeneration = value.Actor.ObjectGeneration.Value,
            TargetNodeRid = Rid(value.TargetNodeRid),
            TargetNodeGeneration = value.TargetNodeGeneration.Value,
            ExpectedAuthorityOwnerGeneration = value.ExpectedAuthorityOwnerGeneration.Value,
            ExpectedOwnerLeaseGeneration = value.ExpectedOwnerLeaseGeneration.Value,
        };

    private static Replay.ActorRouteFence FromWire(Pb.ActorRouteFence value) =>
        new(
            new(new(value.ActorId), new(value.ActorObjectGeneration)),
            Rid(value.TargetNodeRid),
            new(value.TargetNodeGeneration),
            new(value.ExpectedAuthorityOwnerGeneration),
            new(value.ExpectedOwnerLeaseGeneration)
        );

    private static Pb.InstanceRouteV1 ToWire(Replay.InstanceRouteV1 route) =>
        route switch
        {
            Replay.InstanceRouteV1Case0 value => new()
            {
                Case1 = new()
                {
                    TargetNodeRid = Rid(value.TargetNodeRid),
                    TargetNodeGeneration = value.TargetNodeGeneration.Value,
                    TargetSpotId = value.TargetSpotId.Value,
                    InstanceIntent = value.InstanceIntent == Replay.Bool8.True,
                    Authority = new()
                    {
                        ObjectGeneration = value.Authority.ObjectGeneration.Value,
                        OwnerId = value.Authority.OwnerId.Value,
                        AuthorityOwnerGeneration = value.Authority.AuthorityOwnerGeneration.Value,
                        LeaseGeneration = value.Authority.LeaseGeneration.Value,
                        StoreVersion = value.Authority.StoreVersion.Value,
                    },
                },
            },
            Replay.InstanceRouteV1Case1 value => new()
            {
                Case2 = new()
                {
                    TargetNodeRid = Rid(value.TargetNodeRid),
                    TargetNodeGeneration = value.TargetNodeGeneration.Value,
                    TargetSpotId = value.TargetSpotId.Value,
                    TargetMeshName = value.TargetMeshName.Value,
                    StableType = value.StableType.Value,
                    TargetDescriptorVersion = value.TargetDescriptorVersion.Value,
                    DeadlineUnixMs = value.DeadlineUnixMs.Value,
                },
            },
            _ => throw new InvalidDataException("The replay Instance Spot route is invalid."),
        };

    private static Replay.InstanceRouteV1 FromWire(Pb.InstanceRouteV1 route) =>
        route switch
        {
            { Case1: { } value } => new Replay.InstanceRouteV1Case0(
                Replay.InstanceRouteKind.Ready,
                Rid(value.TargetNodeRid),
                new(value.TargetNodeGeneration),
                new(value.TargetSpotId),
                new(
                    new(value.Authority.ObjectGeneration),
                    new(value.Authority.OwnerId),
                    new(value.Authority.AuthorityOwnerGeneration),
                    new(value.Authority.LeaseGeneration),
                    new(value.Authority.StoreVersion)
                ),
                value.InstanceIntent ? Replay.Bool8.True : Replay.Bool8.False
            ),
            { Case2: { } value } => new Replay.InstanceRouteV1Case1(
                Replay.InstanceRouteKind.ColdActivation,
                Rid(value.TargetNodeRid),
                new(value.TargetNodeGeneration),
                new(value.TargetSpotId),
                new(value.TargetMeshName),
                new(value.StableType),
                new(value.TargetDescriptorVersion),
                new(value.DeadlineUnixMs)
            ),
            _ => throw new InvalidDataException("The frozen Instance Spot route is invalid."),
        };

    private static Pb.SendReadyDestination ToWire(Replay.SendReadyDestination destination) =>
        destination switch
        {
            Replay.SendReadyDestinationCase0 value => new()
            {
                Case1 = new() { TargetNodeRid = Rid(value.TargetNodeRid) },
            },
            Replay.SendReadyDestinationCase1 value => new()
            {
                Case2 = new() { ChannelName = value.ChannelName.Value },
            },
            Replay.SendReadyDestinationCase2 value => new()
            {
                Case3 = new() { TargetSpot = ToWire(value.TargetSpot) },
            },
            Replay.SendReadyDestinationCase3 value => new()
            {
                Case4 = new() { TargetActor = ToWire(value.TargetActor) },
            },
            Replay.SendReadyDestinationCase4 value => new()
            {
                Case5 = new()
                {
                    TargetActor = ToWire(value.TargetActor),
                    BindingGeneration = value.BindingGeneration.Value,
                },
            },
            _ => throw new InvalidDataException("The replay send-ready destination is invalid."),
        };

    private static Replay.SendReadyDestination FromWire(Pb.SendReadyDestination destination) =>
        destination switch
        {
            { Case1: { } value } => new Replay.SendReadyDestinationCase0(
                Replay.MeshDestinationKind.Node,
                Rid(value.TargetNodeRid)
            ),
            { Case2: { } value } => new Replay.SendReadyDestinationCase1(
                Replay.MeshDestinationKind.Channel,
                new(value.ChannelName)
            ),
            { Case3: { } value } => new Replay.SendReadyDestinationCase2(
                Replay.MeshDestinationKind.Spot,
                FromWire(value.TargetSpot)
            ),
            { Case4: { } value } => new Replay.SendReadyDestinationCase3(
                Replay.MeshDestinationKind.Actor,
                FromWire(value.TargetActor)
            ),
            { Case5: { } value } => new Replay.SendReadyDestinationCase4(
                Replay.MeshDestinationKind.BoundSession,
                FromWire(value.TargetActor),
                new(value.BindingGeneration)
            ),
            _ => throw new InvalidDataException("The frozen send-ready destination is invalid."),
        };

    private static Pb.ActorMembershipSnapshot ToWire(Replay.ActorMembershipSnapshot value) =>
        new()
        {
            ActorId = value.Actor.ActorId.Value,
            ActorObjectGeneration = value.Actor.ObjectGeneration.Value,
            MembershipSpotId = value.Membership.Spot.SpotId.Value,
            MembershipSpotObjectGeneration = value.Membership.Spot.ObjectGeneration.Value,
        };

    private static Replay.ActorMembershipSnapshot FromWire(Pb.ActorMembershipSnapshot value) =>
        new(
            new(new(value.ActorId), new(value.ActorObjectGeneration)),
            new(new(new(value.MembershipSpotId), new(value.MembershipSpotObjectGeneration)))
        );

    private static Pb.ActorMembershipSnapshot? ToWire(
        Replay.OptionalActorMembershipSnapshot value
    ) =>
        value is Replay.OptionalActorMembershipSnapshotCase1 previous
            ? ToWire(previous.Snapshot)
            : null;

    private static Replay.OptionalActorMembershipSnapshot FromOptionalWire(
        Pb.ActorMembershipSnapshot? value
    ) =>
        value is null
            ? new Replay.OptionalActorMembershipSnapshotCase0(Replay.Bool8.False)
            : new Replay.OptionalActorMembershipSnapshotCase1(Replay.Bool8.True, FromWire(value));

    private static Pb.ActorControlData ToWire(Replay.ActorControlData control) =>
        control switch
        {
            Replay.ActorControlDataCase0 value => new()
            {
                Case1 = new() { Current = ToWire(value.Current) },
            },
            Replay.ActorControlDataCase1 value => new()
            {
                Case2 = new()
                {
                    Previous = ToWire(value.Previous),
                    Current = ToWire(value.Current),
                },
            },
            Replay.ActorControlDataCase2 value => new()
            {
                Case3 = new()
                {
                    Previous = ToWire(value.Previous),
                    Current = ToWire(value.Current),
                },
            },
            Replay.ActorControlDataCase3 value => new()
            {
                Case4 = new() { Current = ToWire(value.Current) },
            },
            Replay.ActorControlDataCase4 value => new()
            {
                Case5 = new() { Previous = ToWire(value.Previous) },
            },
            _ => throw new InvalidDataException("The replay Actor control body is invalid."),
        };

    private static Replay.ActorControlData FromWire(Pb.ActorControlData control) =>
        control switch
        {
            { Case1: { } value } => new Replay.ActorControlDataCase0(
                Replay.ActorLifecycleKind.Created,
                FromWire(value.Current)
            ),
            { Case2: { } value } => new Replay.ActorControlDataCase1(
                Replay.ActorLifecycleKind.Joined,
                FromOptionalWire(value.Previous),
                FromWire(value.Current)
            ),
            { Case3: { } value } => new Replay.ActorControlDataCase2(
                Replay.ActorLifecycleKind.Left,
                FromWire(value.Previous),
                FromWire(value.Current)
            ),
            { Case4: { } value } => new Replay.ActorControlDataCase3(
                Replay.ActorLifecycleKind.Disconnected,
                FromWire(value.Current)
            ),
            { Case5: { } value } => new Replay.ActorControlDataCase4(
                Replay.ActorLifecycleKind.Destroyed,
                FromWire(value.Previous)
            ),
            _ => throw new InvalidDataException("The frozen Actor control body is invalid."),
        };

    private static Pb.FrozenRecordBody.Types.Case11 ToWire(
        Replay.FrozenRecordBodyCase10 value,
        Pb.PayloadDescriptor? descriptor
    )
    {
        var wire = new Pb.FrozenRecordBody.Types.Case11
        {
            TerminalResult = (Pb.RequestTerminalResult)((int)value.TerminalResult + 1),
            PayloadDescriptor = descriptor,
        };
        if (value.FailureCode != Replay.FrameworkErrorCode.None)
            wire.FailureCode = (Pb.FrameworkErrorCode)((int)value.FailureCode + 1);
        return wire;
    }

    private static Replay.FrameworkErrorCode FromWireFailure(
        bool present,
        Pb.FrameworkErrorCode value
    ) => present ? (Replay.FrameworkErrorCode)((int)value - 1) : Replay.FrameworkErrorCode.None;

    private static Pb.RelocationControlData ToWire(Replay.RelocationControlData value)
    {
        var wire = new Pb.RelocationControlData
        {
            Phase = (Pb.RelocationPhase)((int)value.Phase + 1),
            Role = (Pb.RelocationRole)((int)value.Role + 1),
            Relocation = new()
            {
                High = value.Relocation.High.Value,
                Low = value.Relocation.Low.Value,
            },
            Object = ZLinkServiceWireCodec.ToWireRelocationObject(
                ZLinkServiceWireCodec.FromCanonicalObject(value.Object)
            ),
            TerminalResult = (Pb.RequestTerminalResult)((int)value.TerminalResult + 1),
        };
        if (value.FailureCode != Replay.FrameworkErrorCode.None)
            wire.FailureCode = (Pb.FrameworkErrorCode)((int)value.FailureCode + 1);
        return wire;
    }

    private static Replay.RelocationControlData FromWire(Pb.RelocationControlData value) =>
        new(
            (Replay.RelocationPhase)((int)value.Phase - 1),
            (Replay.RelocationRole)((int)value.Role - 1),
            new(new(value.Relocation.High), new(value.Relocation.Low)),
            ZLinkServiceWireCodec.ToCanonicalObject(
                ZLinkServiceWireCodec.ProjectRelocationObject(value.Object)
            ),
            (Replay.RequestTerminalResult)((int)value.TerminalResult - 1),
            FromWireFailure(value.HasFailureCode, value.FailureCode)
        );
}
