using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceRuntimeFoundationTests
{
    [Theory]
    [InlineData(1024)]
    [InlineData(17 * 1024 * 1024)]
    public void FrameworkMultipart_Encodes_Without_A_RouteMesh_Message_Bound(int partLength)
    {
        var parts = new ReadOnlyMemory<byte>[] { new byte[partLength] };

        var expectedLength = 2L * sizeof(uint) + partLength;
        var encoded = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts);

        Assert.Equal(expectedLength, encoded.LongLength);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(encoded, out var decoded)
        );
        try
        {
            Assert.Equal(partLength, Assert.Single(decoded).Size);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(decoded);
        }
    }

    [Fact]
    public void FrameworkMultipart_Message_Preserves_Wire_And_Decodes_Borrowed_Spans()
    {
        using var header = Message.From(new byte[] { 1, 2, 3 });
        using var body = Message.From(new byte[] { 4, 5, 6, 7 });
        IReadOnlyList<Message> parts = [header, body];
        var expectedWire = Convert.FromHexString("00000002000000030102030000000404050607");

        using var encoded = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
            parts
        );

        Assert.Equal(expectedWire, encoded.ToArray());
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(encoded, out var decoded)
        );
        Assert.Equal(parts.Count, decoded.Count);
        Assert.Equal(new byte[] { 1, 2, 3 }, decoded.GetSpan(0).ToArray());
        Assert.Equal(new byte[] { 4, 5, 6, 7 }, decoded.GetSpan(1).ToArray());
        var copiedView = decoded;
        Assert.Equal(new byte[] { 4, 5, 6, 7 }, copiedView.GetMemory(1).ToArray());
    }

    [Fact]
    public void MessageFollow_RoundTripsVersionedInfrastructureRecord()
    {
        var source = new ZLinkServiceWireCodec.MessageFollowRoute(
            ZLinkServiceWireCodec.MessageFollowActorKind,
            "actor-1",
            11,
            RoutingId.From("source-node"),
            12,
            13,
            14
        );
        var target = new ZLinkServiceWireCodec.MessageFollowRoute(
            ZLinkServiceWireCodec.MessageFollowActorKind,
            "actor-1",
            11,
            RoutingId.From("target-node"),
            15,
            16,
            17
        );
        var record = new ZLinkServiceWireCodec.MessageFollowRecord(
            source,
            target,
            1,
            3,
            4096,
            new MeshOperationId(21, 22),
            23
        );

        var encoded = ZLinkServiceWireCodec.EncodeMessageFollow(record);

        var parsed = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.MessageFollow, parsed.CommandCase);
        Assert.Equal(1U, parsed.MessageFollow.Route.HopCount);
        Assert.Equal(encoded, parsed.ToByteArray());
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(encoded, out var wire, out var error)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.True(
            ZLinkServiceWireCodec.TryProjectMessageFollow(wire.MessageFollow, out var decoded)
        );
        Assert.Equal(record, decoded);
        Assert.Equal(encoded, ZLinkServiceWireCodec.EncodeMessageFollow(decoded));
    }

    [Fact]
    public void MessageFollow_RejectsFramingViolationsAndAcceptsVolumeMetadata()
    {
        var route = new ZLinkServiceWireCodec.MessageFollowRoute(
            ZLinkServiceWireCodec.MessageFollowSpotKind,
            "spot-1",
            3,
            RoutingId.From("node"),
            4,
            5,
            6
        );
        var encoded = ZLinkServiceWireCodec.EncodeMessageFollow(
            new ZLinkServiceWireCodec.MessageFollowRecord(
                route,
                route,
                8,
                1024,
                16 * 1024 * 1024,
                new MeshOperationId(7, 8),
                0
            )
        );

        var missingHop = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        missingHop.MessageFollow.Route.ClearHopCount();
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                missingHop.ToByteArray(),
                out _,
                out var fieldError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, fieldError);

        var trailing = encoded.Concat(new byte[] { 0 }).ToArray();
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(trailing, out _, out var trailingError)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailingError);

        var volumeRecord = new ZLinkServiceWireCodec.MessageFollowRecord(
            route,
            route,
            1,
            uint.MaxValue,
            uint.MaxValue,
            new MeshOperationId(1, 1),
            0
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                ZLinkServiceWireCodec.EncodeMessageFollow(volumeRecord),
                out var volumeWire,
                out var volumeError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, volumeError);
        Assert.True(
            ZLinkServiceWireCodec.TryProjectMessageFollow(
                volumeWire.MessageFollow,
                out var decodedVolumeRecord
            )
        );
        Assert.Equal(volumeRecord, decodedVolumeRecord);
    }

    [Fact]
    public void BoundSessionReplaced_MatchesCanonicalWireFixture()
    {
        var record = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
            new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                "actor-a",
                1,
                RoutingId.From("actor-owner"),
                2,
                3,
                4
            ),
            new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                RoutingId.From("session-owner"),
                5,
                "session-runtime",
                6,
                RoutingId.From("session-a"),
                7
            )
        );

        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/bound-session-replaced-v2.json"
        );
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        var expected = Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical")[0].GetProperty("framesHex")[0].GetString()!
        );

        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionReplaced(record);
        Assert.Equal(expected, encoded);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(encoded, out var wire, out var error)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(
            record,
            ZLinkServiceWireCodec.ProjectBoundSessionReplaced(wire.BoundSessionReplaced)
        );

        var trailing = encoded.Append((byte)0).ToArray();
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(trailing, out _, out var trailingError)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailingError);
    }

    [Fact]
    public async Task BoundSessionReplaced_Transport_Requires_The_Admitted_Authority_And_Retired_Owner_Lifecycles()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var authority = new ZLinkManagedMeshNode(context, "actors");
        await using var retiredOwner = new ZLinkManagedMeshNode(context, "actors");
        await using var monitor = retiredOwner.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var authorityRid = RoutingId.From($"authority-{suffix}");
        var retiredOwnerRid = RoutingId.From($"retired-{suffix}");
        var authorityEndpoint = $"inproc://authority-{suffix}";
        var retiredOwnerEndpoint = $"inproc://retired-{suffix}";
        var notifications = 0;

        authority.SetRoutingId(authorityRid);
        authority.SetBind(authorityEndpoint);
        authority.ConnectPeer(retiredOwnerEndpoint, retiredOwnerRid);
        retiredOwner.SetRoutingId(retiredOwnerRid);
        retiredOwner.SetBind(retiredOwnerEndpoint);
        retiredOwner.SetBoundSessionReplacedNotificationHandler(
            (_, _) => Interlocked.Increment(ref notifications)
        );
        retiredOwner.Start();
        authority.Start();

        await WaitUntilAsync(() =>
            authority.Status().AdmittedPeerCount == 1
            && retiredOwner.Status().AdmittedPeerCount == 1
        );
        var authorityGeneration = Assert.Single(retiredOwner.Peers()).LifecycleGeneration;
        var retiredOwnerGeneration = Assert.Single(authority.Peers()).LifecycleGeneration;

        ZLinkServiceWireCodec.BoundSessionReplacedRecord Record(
            RoutingId sourceRid,
            ulong sourceGeneration,
            ulong ownerGeneration
        ) =>
            new(
                new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                    "actor-a",
                    ObjectGeneration: 17,
                    sourceRid,
                    sourceGeneration,
                    ExpectedAuthorityOwnerGeneration: 19,
                    ExpectedOwnerLeaseGeneration: 23
                ),
                new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                    retiredOwnerRid,
                    ownerGeneration,
                    "retired-owner",
                    SessionOwnerLeaseGeneration: 29,
                    RoutingId.From("retired-session"),
                    RetiredBindingGeneration: 31
                )
            );

        Assert.True(
            authority.TrySendBoundSessionReplacedNotification(
                retiredOwnerRid,
                Record(authorityRid, authorityGeneration, retiredOwnerGeneration)
            )
        );
        await WaitUntilAsync(() => Volatile.Read(ref notifications) == 1);

        var protocolErrors = monitor.Status().ProtocolErrors;
        Assert.True(
            authority.TrySendBoundSessionReplacedNotification(
                retiredOwnerRid,
                Record(
                    RoutingId.From("forged-authority"),
                    authorityGeneration,
                    retiredOwnerGeneration
                )
            )
        );
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.Equal(1, Volatile.Read(ref notifications));

        protocolErrors = monitor.Status().ProtocolErrors;
        Assert.True(
            authority.TrySendBoundSessionReplacedNotification(
                retiredOwnerRid,
                Record(authorityRid, authorityGeneration + 1, retiredOwnerGeneration)
            )
        );
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.Equal(1, Volatile.Read(ref notifications));

        protocolErrors = monitor.Status().ProtocolErrors;
        Assert.True(
            authority.TrySendBoundSessionReplacedNotification(
                retiredOwnerRid,
                Record(authorityRid, authorityGeneration, retiredOwnerGeneration + 1)
            )
        );
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.Equal(1, Volatile.Read(ref notifications));
    }

    [Fact]
    public void GeneratedLivenessFixtures_DecodeWithExactErrors()
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/service-decoder-fixtures-v2.json"
        );
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));

        foreach (
            var fixture in document
                .RootElement.GetProperty("canonical")
                .EnumerateArray()
                .Where(fixture => fixture.TryGetProperty("framesHex", out _))
        )
        {
            var bytes = Convert.FromHexString(fixture.GetProperty("framesHex")[0].GetString()!);
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeLiveness(
                    bytes,
                    out var record,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal(
                fixture.GetProperty("name").GetString() == "livenessProbe"
                    ? WireCommand.LivenessProbe
                    : WireCommand.LivenessAck,
                record.Command
            );
            Assert.Equal(0x0102030405060708UL, record.ProbeId);
            Assert.Equal(
                bytes,
                ZLinkServiceWireCodec.EncodeLiveness(record.Command, record.ProbeId)
            );
        }

        var reject = document.RootElement.GetProperty("reject").EnumerateArray().Take(4).ToArray();
        Assert.Equal(4, reject.Length);
        foreach (var fixture in reject)
        {
            var bytes = Convert.FromHexString(fixture.GetProperty("framesHex")[0].GetString()!);
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeLiveness(bytes, out _, out var error)
            );
            Assert.Equal(
                fixture.GetProperty("layer").GetString() == "parse"
                    ? ZLinkServiceWireCodec.DecodeError.TruncatedField
                    : ZLinkServiceWireCodec.DecodeError.InvalidField,
                error
            );
        }
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeLiveness(
                Convert.FromHexString("004D0105000102030405060708"),
                out _,
                out _
            )
        );
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeLiveness(
                Convert.FromHexString("5A4D0105010102030405060708"),
                out _,
                out _
            )
        );
    }

    [Fact]
    public void WireCodec_UsesGeneratedConstantsAndUtf8Bounds()
    {
        var encoded = ZLinkServiceWireCodec.EncodeLiveness(WireCommand.LivenessProbe, 1);
        Assert.Equal(Pb.ServiceRecord.LivenessProbeFieldNumber, (int)WireCommand.LivenessProbe);
        Assert.Equal(Convert.FromHexString("2A020801"), encoded);

        var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
            WireCommand.ChannelSend,
            0,
            "가",
            null,
            1
        );
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(head, out var record, out _, 1));
        Assert.Equal("가", record.ChannelSend.ChannelName);
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(
                WireCommand.ChannelSend,
                0,
                new string('a', 256),
                null,
                1
            )
        );
    }

    [Fact]
    public void InfrastructureIngress_ValidatesCommandAndMultipartBounds()
    {
        using var liveness = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeLiveness(WireCommand.LivenessProbe, 1)
        );
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([liveness], out var command));
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.LivenessProbe, command.CommandCase);

        using var applicationPayload = Message.From(
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                new ReadOnlyMemory<byte>[] { new byte[] { 1, 2, 3 } }
            )
        );
        using var application = Message.From(
            ZLinkServiceWireCodec.EncodeApplicationRecord(
                WireCommand.NodeSend,
                0,
                null,
                default,
                applicationPayload.Size
            )
        );
        using var applicationRecordFrame = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            application.AsReadOnlySpan(),
            applicationPayload.AsReadOnlySpan()
        );
        Assert.True(
            ZLinkManagedMeshNode.TryDecodeIngressRecord(
                [applicationRecordFrame],
                out var applicationRecord
            )
        );
        Assert.True(
            ZLinkManagedMeshNode.IsApplicationIngressCommand(applicationRecord.CommandCase)
        );

        using var applicationReply = Message.From(
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                1,
                RequestResult.Ok,
                0,
                applicationPayload.Size
            )
        );
        using (
            var reply = ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                1,
                [
                    ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        applicationReply.AsReadOnlySpan(),
                        applicationPayload.AsReadOnlySpan()
                    ),
                ]
            )
        )
            Assert.NotNull(reply.ApplicationPayloadView);

        using var largeReplyPayload = Message.From(
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                new ReadOnlyMemory<byte>[] { new byte[(256 * 1024) + 1] }
            )
        );
        using (
            var reply = ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                1,
                [
                    ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        applicationReply.AsReadOnlySpan(),
                        largeReplyPayload.AsReadOnlySpan()
                    ),
                ]
            )
        )
            Assert.NotNull(reply.ApplicationPayloadView);

        using var invalidReplyPayload = Message.From(new byte[] { 1, 2, 3 });
        Assert.Throws<ZlinkRequestException>(() =>
            ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                1,
                [
                    ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        applicationReply.AsReadOnlySpan(),
                        invalidReplyPayload.AsReadOnlySpan()
                    ),
                ]
            )
        );
        using var extraReplyPart = Message.From(new byte[] { 5 });
        Assert.Throws<ZlinkRequestException>(() =>
            ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                1,
                [
                    ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        applicationReply.AsReadOnlySpan(),
                        applicationPayload.AsReadOnlySpan()
                    ),
                    Message.From(extraReplyPart.AsReadOnlySpan()),
                ]
            )
        );

        using var relocationGolden = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/relocation-control-v2.json")
            )
        );
        byte[][] ReadData(string name) =>
            relocationGolden
                .RootElement.GetProperty("canonical")
                .EnumerateArray()
                .Single(example => example.GetProperty("name").GetString() == name)
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(frame => Convert.FromHexString(frame.GetString()!))
                .ToArray();
        using var relocationData = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ReadData("relocationDataWithoutDescriptorOrFrame")[0]
        );
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([relocationData], out command));
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.RelocationData, command.CommandCase);

        using var relocationHead = Message.From(ReadData("relocationDataPostCaptureIngress")[0]);
        using var largeRelocationPayload = Message.From(new byte[(256 * 1024) + 1]);
        using var relocationRecord = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            relocationHead.AsReadOnlySpan(),
            largeRelocationPayload.AsReadOnlySpan()
        );
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([relocationRecord], out command));
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.RelocationData, command.CommandCase);
        Assert.False(
            ZLinkManagedMeshNode.TryDecodeIngressRecord([relocationData, applicationPayload], out _)
        );

        var hello = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            "orders",
            "tcp://localhost:12345",
            1,
            1,
            new Dictionary<string, uint>()
        );
        using var outer = new MemoryStream();
        outer.Write(hello);
        using (var encoder = new CodedOutputStream(outer, leaveOpen: true))
        {
            encoder.WriteTag(1000, WireFormat.WireType.LengthDelimited);
            encoder.WriteBytes(ByteString.CopyFrom(new byte[256 * 1024]));
        }
        using var oversized = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, outer.ToArray());
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([oversized], out _));

        var tooMany = Enumerable
            .Range(0, 65)
            .Select(_ => Message.From(ReadOnlySpan<byte>.Empty))
            .ToArray();
        try
        {
            Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord(tooMany, out _));
        }
        finally
        {
            foreach (var part in tooMany)
                part.Dispose();
        }
    }

    [Fact]
    public void RouteAdmission_RoundTripsDeterministicDescriptor()
    {
        var channels = new Dictionary<string, uint>(StringComparer.Ordinal)
        {
            ["worker"] = 75,
            ["admin"] = 0,
        };

        var encoded = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            "orders",
            "tcp://127.0.0.1:7070",
            17,
            23,
            channels
        );

        var wire = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        Assert.Equal(2U, wire.Hello.WireMajor);
        Assert.Equal(17UL, wire.Hello.Admission.Case1.RouteMesh.LifecycleGeneration);
        Assert.Equal(encoded, wire.ToByteArray());

        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                encoded,
                out var command,
                out var admission,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(WireCommand.Hello, command);
        Assert.Equal("orders", admission.MeshName);
        Assert.Equal("tcp://127.0.0.1:7070", admission.AdvertisedEndpoint);
        Assert.Equal(17UL, admission.LifecycleGeneration);
        Assert.Equal(23UL, admission.DescriptorRevision);
        Assert.Equal(0U, admission.Channels["admin"]);
        Assert.Equal(75U, admission.Channels["worker"]);
        Assert.Equal(ZLinkServiceSecurityIdentity.Plaintext, admission.SecurityIdentity);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, admission.RuntimeState);
        Assert.Equal(0, admission.ApplicationVersion);
        Assert.Equal(0, admission.ObjectRole);
        Assert.Equal(100U, admission.PlacementWeight);
        Assert.Equal(10_000U, admission.ActiveCapacityLimit);
        Assert.Equal(128U, admission.PendingCapacityLimit);
        Assert.Equal(0U, admission.ActiveCapacityUsed);
        Assert.Equal(0U, admission.PendingCapacityUsed);
        var extension = admission.Descriptor!.Extension;
        Assert.True(extension.HasApplicationVersion);
        Assert.Empty(extension.SpotTypes.Items);
        Assert.Empty(extension.StatefulCapabilities.Items);
        Assert.Equal("framework-service-v15", Assert.Single(extension.ProtocolCapabilities.Items));
        Assert.True(extension.HasPlacementWeight);
        Assert.True(extension.HasPendingCapacityLimit);
        Assert.True(extension.HasActiveCapacityUsed);
        Assert.True(extension.HasPendingCapacityUsed);
        Assert.Equal(
            encoded,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                command,
                admission.MeshName,
                admission.AdvertisedEndpoint,
                admission.LifecycleGeneration,
                admission.DescriptorRevision,
                admission.Channels,
                admission.ObjectRole,
                admission.RuntimeState,
                admission.SecurityIdentity
            )
        );
    }

    [Fact]
    public void RouteAdmission_PreservesUnknownExtensionFields()
    {
        var encoded = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            "orders",
            "tcp://127.0.0.1:7070",
            17,
            23,
            new Dictionary<string, uint>(StringComparer.Ordinal) { ["worker"] = 75 }
        );
        var original = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        var descriptor = original.Hello.Admission.Case1.RouteMesh;
        // Field 13 is unknown to DescriptorExtension. Its wire type is length-delimited.
        var extendedBytes = descriptor
            .Extension.ToByteArray()
            .Concat(new byte[] { 0x6a, 2, 0xaa, 0xbb })
            .ToArray();
        descriptor.Extension = Pb.DescriptorExtension.Parser.ParseFrom(extendedBytes);
        var extended = original.ToByteArray();

        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                extended,
                out _,
                out var admission,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(extendedBytes, admission.Descriptor!.Extension.ToByteArray());
        Assert.Equal(descriptor.ToByteArray(), admission.Descriptor.ToByteArray());
        Assert.Equal(
            extended,
            ZLinkServiceWireCodec.EncodeRouteAdmission(WireCommand.Hello, admission)
        );
    }

    [Fact]
    public void RouteAdmission_Preserves_Object_Role()
    {
        var encoded = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            "orders",
            "tcp://127.0.0.1:7070",
            17,
            23,
            new Dictionary<string, uint>(StringComparer.Ordinal),
            (byte)ZLinkMeshNodeObjectRole.Client
        );

        var admission = DecodeAdmission(encoded);

        Assert.Equal((byte)ZLinkMeshNodeObjectRole.Client, admission.ObjectRole);
    }

    [Theory]
    [InlineData(
        (byte)WireCommand.Hello,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        false,
        (byte)ZLinkServiceAdmissionDecision.Accept
    )]
    [InlineData(
        (byte)WireCommand.Admit,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        false,
        (byte)ZLinkServiceAdmissionDecision.Accept
    )]
    [InlineData(
        (byte)WireCommand.Update,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        false,
        (byte)ZLinkServiceAdmissionDecision.Accept
    )]
    [InlineData(
        (byte)WireCommand.Hello,
        23UL,
        ZLinkFrameworkRuntimeState.Preparing,
        false,
        (byte)ZLinkServiceAdmissionDecision.Idempotent
    )]
    [InlineData(
        (byte)WireCommand.Hello,
        22UL,
        ZLinkFrameworkRuntimeState.Serving,
        false,
        (byte)ZLinkServiceAdmissionDecision.Reject
    )]
    [InlineData(
        (byte)WireCommand.Hello,
        23UL,
        ZLinkFrameworkRuntimeState.Serving,
        false,
        (byte)ZLinkServiceAdmissionDecision.Reject
    )]
    [InlineData(
        (byte)WireCommand.Hello,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        true,
        (byte)ZLinkServiceAdmissionDecision.Reject
    )]
    [InlineData(
        (byte)WireCommand.Admit,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        true,
        (byte)ZLinkServiceAdmissionDecision.Reject
    )]
    [InlineData(
        (byte)WireCommand.Update,
        24UL,
        ZLinkFrameworkRuntimeState.Serving,
        true,
        (byte)ZLinkServiceAdmissionDecision.Reject
    )]
    public void AdmissionGuard_SameLifecycleNewerRevisionChangesOnlyMutableFields(
        byte command,
        ulong revision,
        ZLinkFrameworkRuntimeState runtimeState,
        bool changeEndpoint,
        byte expected
    )
    {
        ZLinkServiceWireCodec.AdmissionRecord Descriptor(
            ulong value,
            ZLinkFrameworkRuntimeState state,
            string endpoint
        ) =>
            DecodeAdmission(
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    "orders",
                    endpoint,
                    17,
                    value,
                    new Dictionary<string, uint> { ["worker"] = 75 },
                    runtimeState: state
                )
            );

        const string Endpoint = "tcp://127.0.0.1:7070";
        var current = Descriptor(23, ZLinkFrameworkRuntimeState.Preparing, Endpoint);
        var incoming = Descriptor(
            revision,
            runtimeState,
            changeEndpoint ? "tcp://127.0.0.1:7071" : Endpoint
        );

        Assert.Equal(
            (ZLinkServiceAdmissionDecision)expected,
            ZLinkServiceAdmissionGuard.Evaluate(current, (WireCommand)command, incoming)
        );
    }

    [Fact]
    public void AdmissionGuard_ValidatesRevisionAndImmutableFieldsBeforeMutation()
    {
        var channels = new Dictionary<string, uint>(StringComparer.Ordinal) { ["worker"] = 75 };
        var current = DecodeAdmission(
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                "orders",
                "tcp://127.0.0.1:7070",
                17,
                23,
                channels
            )
        );

        Assert.Equal(
            ZLinkServiceAdmissionDecision.Idempotent,
            ZLinkServiceAdmissionGuard.Evaluate(current, WireCommand.Update, current)
        );

        var newer = DecodeAdmission(
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Update,
                "orders",
                "tcp://127.0.0.1:7070",
                17,
                24,
                new Dictionary<string, uint>(StringComparer.Ordinal) { ["worker"] = 25 }
            )
        );
        Assert.Equal(
            ZLinkServiceAdmissionDecision.Accept,
            ZLinkServiceAdmissionGuard.Evaluate(current, WireCommand.Update, newer)
        );

        var sameRevisionDifferentBytes = DecodeAdmission(
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Update,
                "orders",
                "tcp://127.0.0.1:7070",
                17,
                23,
                new Dictionary<string, uint>(StringComparer.Ordinal) { ["worker"] = 25 }
            )
        );
        Assert.Equal(
            ZLinkServiceAdmissionDecision.Reject,
            ZLinkServiceAdmissionGuard.Evaluate(
                current,
                WireCommand.Update,
                sameRevisionDifferentBytes
            )
        );

        var immutableMutationBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Update,
            "orders",
            "tcp://127.0.0.1:7070",
            17,
            24,
            channels
        );
        var securityOffset = FindSequence(immutableMutationBytes, "default"u8);
        "changed"u8.CopyTo(immutableMutationBytes.AsSpan(securityOffset));
        var immutableMutation = DecodeAdmission(immutableMutationBytes);
        foreach (var command in new[] { WireCommand.Hello, WireCommand.Admit, WireCommand.Update })
            Assert.Equal(
                ZLinkServiceAdmissionDecision.Reject,
                ZLinkServiceAdmissionGuard.Evaluate(current, command, immutableMutation)
            );
        Assert.True(
            ZLinkServiceAdmissionGuard.MatchesExpectedRoute(
                "tcp://127.0.0.1:7070",
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration,
                current
            )
        );
        Assert.True(
            ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                "tcp://127.0.0.1:7070",
                ZLinkServiceSecurityIdentity.Plaintext,
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration,
                current with
                {
                    SecurityIdentity = "default",
                }
            )
        );
        Assert.False(
            ZLinkServiceAdmissionGuard.MatchesExpectedRoute(
                "tcp://127.0.0.1:7071",
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration,
                current
            )
        );
        Assert.False(
            ZLinkServiceAdmissionGuard.MatchesExpectedRoute(
                "tcp://127.0.0.1:7070",
                "different-security",
                current.LifecycleGeneration,
                current
            )
        );
        Assert.False(
            ZLinkServiceAdmissionGuard.MatchesExpectedRoute(
                "tcp://127.0.0.1:7070",
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration + 1,
                current
            )
        );
        Assert.True(
            ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                "tcp://127.0.0.1:7070",
                ZLinkServiceSecurityIdentity.Plaintext,
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration,
                current
            )
        );
        Assert.False(
            ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                "tcp://127.0.0.1:7070",
                "tls:configured",
                ZLinkServiceSecurityIdentity.Plaintext,
                current.LifecycleGeneration,
                current with
                {
                    SecurityIdentity = "tls:configured",
                }
            )
        );

        Assert.Equal(
            ZLinkServiceAdmissionDecision.Reject,
            ZLinkServiceAdmissionGuard.Evaluate(null, WireCommand.Update, newer)
        );
    }

    [Fact]
    public void SpotPeerMonitoring_MapsSignedAdmittedChannelWeight()
    {
        var peer = new MeshNodePeer(
            ConnectionIntentId: 7,
            Source: MeshPeerSource.Manual,
            State: MeshPeerState.Admitted,
            RoutingId: RoutingId.From("mesh-z"),
            LifecycleGeneration: 17,
            DescriptorRevision: 3,
            Endpoint: "tcp://127.0.0.1:7002",
            ChannelCount: 2,
            LastError: 0,
            LastChangedMs: 41
        );

        var mapped = peer.ToFramework("tcp://127.0.0.1:7001", new MeshPeerChannel("orders", 75));

        Assert.Equal("orders", mapped.ChannelName);
        Assert.Equal(75, mapped.Weight);
        Assert.IsType<int>(mapped.Weight);
        Assert.Equal("tcp://127.0.0.1:7001", mapped.LocalEndpoint);
        Assert.NotEqual((int)peer.ChannelCount, mapped.Weight);
    }

    [Fact]
    public void Golden_ReplyHeader_PinsProtobufTailPresenceAndLayout()
    {
        // Independent protoc ServiceRecord bytes from the pinned schema.
        Assert.Equal(
            Convert.FromHexString("A201080807100122024200"),
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(7, RequestResult.Ok, 0, null)
        );
        Assert.Equal(
            Convert.FromHexString("A2010A08081067180F22024200"),
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                8,
                RequestResult.NotFound,
                (uint)Pb.FrameworkErrorCode.RequestTargetNotFound,
                null
            )
        );

        var tail = new Pb.RequestSpecificTail
        {
            Case1 = new()
            {
                ActorId = "actor",
                ActorObjectGeneration = 1,
                SpotId = "room",
                SpotGeneration = 2,
                MembershipEpoch = 3,
                AuthorityOwnerGeneration = 4,
            },
        };
        var tailed = Convert.FromHexString(
            "A2011D0808100122170A150A056163746F7210011A04726F6F6D200228033004"
        );
        Assert.Equal(
            tailed,
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                8,
                RequestResult.Ok,
                0,
                null,
                Pb.MeshOperationKind.ActorLookup,
                tail
            )
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                tailed,
                out var decoded,
                out var decodeError,
                originalOperationKind: Pb.MeshOperationKind.ActorLookup
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, decodeError);
        Assert.Equal(tail, decoded.Reply.Tail);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                tailed,
                out _,
                out _,
                originalOperationKind: Pb.MeshOperationKind.NodeRequest
            )
        );
    }

    [Fact]
    public void ApplicationAndReplyRecords_RoundTripExactTerminalFields()
    {
        // Channel metadata lives in the channel envelope. Node metadata is part of the ServiceRecord.
        var metadata = new Pb.MetadataFrame
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "tenant", Value = "alpha" },
            },
        };
        using var requestHeader = ZLinkEnvelopeCodec.EncodeHeader(
            new(
                ZLinkMessageKind.Request,
                "worker",
                "request",
                "application/json",
                "correlation",
                null,
                null,
                null,
                null
            )
        );
        var request = ZLinkManagedMeshNode.CreateApplicationWire(
            WireCommand.ChannelRequest,
            41,
            "worker",
            [requestHeader],
            metadata
        );
        try
        {
            Assert.Single(request);
            Assert.True(ZLinkRecordCodec.TryRead(request, ZLinkRecordKind.Service, out var frame));
            Assert.Equal(
                Convert.FromHexString(
                    "9A014408291206776F726B65721A380A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274"
                ),
                frame.Head.ToArray()
            );
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeWireRecord(
                    request,
                    out var application,
                    out _,
                    out var requestError
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, requestError);
            Assert.Equal(41UL, application.ChannelRequest.Correlation);
            Assert.Equal("worker", application.ChannelRequest.ChannelName);
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var view)
            );
            using var receivedHeader = Message.From(view.GetSpan(0));
            Assert.Equal(
                "alpha",
                ZLinkEnvelopeCodec.DecodeHeader(receivedHeader).Metadata!["tenant"]
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(request);
        }

        const uint workerTimedOut = (uint)Pb.FrameworkErrorCode.WorkerTimedOut;
        byte[] legal = Convert.FromHexString("A2010A0829106A181422024200");
        Assert.Equal(
            legal,
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                41,
                RequestResult.InternalError,
                workerTimedOut,
                null,
                Pb.MeshOperationKind.ChannelRequest
            )
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                legal,
                out var terminal,
                out var replyError,
                originalOperationKind: Pb.MeshOperationKind.ChannelRequest
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, replyError);
        Assert.Equal(41UL, terminal.Reply.Correlation);
        Assert.Equal(Pb.RequestTerminalResult.InternalError, terminal.Reply.TerminalResult);
        Assert.Equal(Pb.FrameworkErrorCode.WorkerTimedOut, terminal.Reply.FailureCode);

        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                41,
                RequestResult.TimedOut,
                workerTimedOut,
                null,
                Pb.MeshOperationKind.ChannelRequest
            )
        );

        foreach (
            var hex in new[]
            {
                "A20113082910FDFFFFFFFFFFFFFFFF01181422024200", // Unknown terminal.
                "A2010A08291066181422024200", // Boundary terminal with a failure code.
                "A2010A08291069180422024200", // ProtocolError with ActorAlreadyExists.
                "A2010A08291067181322024200", // NotFound with WorkerQueueFull.
            }
        )
        {
            var illegal = Convert.FromHexString(hex);
            Assert.False(
                ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    illegal,
                    out var parsed,
                    out var illegalError,
                    originalOperationKind: Pb.MeshOperationKind.ChannelRequest
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, illegalError);
            Assert.Equal(41UL, parsed.Reply.Correlation);
            var rejection = Assert.Throws<ZlinkRequestException>(() =>
                ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                    41,
                    [ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, illegal)],
                    Pb.MeshOperationKind.ChannelRequest
                )
            );
            Assert.Equal(ZlinkRequestException.ErrorCode.ProtocolError, rejection.Result);
        }

        var protocolError = Convert.FromHexString("A2010A08291069181122024200");
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                protocolError,
                out var valid,
                out var protocolErrorDecode,
                originalOperationKind: Pb.MeshOperationKind.ChannelRequest
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, protocolErrorDecode);
        Assert.Equal(Pb.FrameworkErrorCode.RequestProtocolError, valid.Reply.FailureCode);
        var terminalError = Assert.Throws<ZLinkRequestTerminalException>(() =>
            ZLinkManagedMeshNode.DecodeDirectApplicationReply(
                41,
                [ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, protocolError)],
                Pb.MeshOperationKind.ChannelRequest
            )
        );
        Assert.Equal(RequestResult.ProtocolError, terminalError.Result);
        Assert.Equal((int)Pb.FrameworkErrorCode.RequestProtocolError, terminalError.FailureErrno);
    }

    [Fact]
    public void Liveness_AdmissionImmediatelyMakesFirstProbeDue_PerTransportLivenessSection3()
    {
        var liveness = new ZLinkServiceLiveness(0);
        Assert.True(liveness.TryGetProbe(0, out var first));
        Assert.NotEqual(0UL, first);
        Assert.False(liveness.TryGetProbe(5 * Stopwatch.Frequency - 1, out _));
        Assert.True(liveness.TryGetProbe(5 * Stopwatch.Frequency, out var periodic));
        Assert.Equal(first, periodic);
    }

    [Fact]
    public void Liveness_PreviousAckIsReceiveEvidenceWithoutClearingOutstandingProbe()
    {
        var frequency = Stopwatch.Frequency;
        var liveness = new ZLinkServiceLiveness(0);
        Assert.True(liveness.TryGetProbe(5 * frequency, out var probe));
        Assert.False(liveness.Acknowledge(probe + 1, 14 * frequency));
        Assert.False(liveness.IsExpired(15 * frequency));
        Assert.Equal(probe, liveness.OutstandingProbeId);
        Assert.True(liveness.TryGetProbe(20 * frequency, out var repeated));
        Assert.Equal(probe, repeated);
        Assert.True(liveness.IsExpired(29 * frequency));
    }

    [Fact]
    public void Liveness_NextActivityKeepsAnEarlyTimerWakeAtTheSameProbeDeadline()
    {
        var liveness = new ZLinkServiceLiveness(0);
        Assert.True(liveness.TryGetProbe(5 * Stopwatch.Frequency, out _));
        Assert.Equal(
            TimeSpan.FromSeconds(5),
            liveness.TimeUntilNextActivity(5 * Stopwatch.Frequency)
        );
        Assert.False(liveness.TryGetProbe(10 * Stopwatch.Frequency - 1, out _));
        Assert.Equal(
            TimeSpan.FromMilliseconds(1),
            liveness.TimeUntilNextActivity(10 * Stopwatch.Frequency - 1)
        );
        Assert.True(liveness.TryGetProbe(10 * Stopwatch.Frequency, out _));
        liveness.RecordReceived(14 * Stopwatch.Frequency);
        Assert.Equal(
            TimeSpan.FromSeconds(1),
            liveness.TimeUntilNextActivity(14 * Stopwatch.Frequency)
        );
    }

    [Fact]
    public async Task Liveness_LateSuccessfulReplyIsRecordedByExistingDiscardOwner()
    {
        var time = new ControllableTimeProvider();
        var admission = new ZLinkServiceLiveness(time.GetTimestamp(), time);
        using var stop = new CancellationTokenSource();
        var discarded = false;
        using var completion = new ZLinkRequestCompletion<IReadOnlyList<Message>>(
            stop.Token,
            discardResult: parts =>
            {
                discarded = true;
                ZLinkMessageParts.DisposeAll(parts);
            },
            receiveAdmission: admission
        );
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await completion.Task);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(14));
        completion.Complete(Array.Empty<Message>());
        Assert.True(discarded);
        Assert.False(admission.IsExpired(15 * time.TimestampFrequency));
        Assert.True(admission.IsExpired(29 * time.TimestampFrequency));
    }

    [Fact]
    public void Liveness_AnyRecordMatchesSharedFourLanguageContract()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        const string relative = "framework/test/fixtures/liveness-any-record.tsv";
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, relative)))
            directory = directory.Parent;
        Assert.NotNull(directory);
        var rows = File.ReadLines(Path.Combine(directory!.FullName, relative))
            .Where(row => row.Length != 0 && !row.StartsWith('#'))
            .ToArray();
        Assert.Equal(9, rows.Length);
        foreach (var row in rows)
        {
            var fields = row.Split('\t');
            var current = new ZLinkServiceLiveness(0);
            Assert.True(current.TryGetProbe(5 * Stopwatch.Frequency, out _));
            var receipt = current;
            if (fields[0] == "retired_connection")
                current = new ZLinkServiceLiveness(6 * Stopwatch.Frequency);
            else if (fields[0] == "other_connection")
                receipt = new ZLinkServiceLiveness(0);
            var received = long.Parse(fields[1]) * Stopwatch.Frequency / 1000;
            if (fields[0] == "previous_ack")
                Assert.False(current.Acknowledge(2, received));
            else
                receipt.RecordReceived(received);
            var alive = long.Parse(fields[2]) * Stopwatch.Frequency / 1000;
            Assert.False(current.IsExpired(alive));
            Assert.True(current.TryGetProbe(alive, out _));
            Assert.True(current.IsExpired(long.Parse(fields[3]) * Stopwatch.Frequency / 1000));
        }
    }

    [Fact]
    public void Liveness_RetransmitsOutstandingProbeAndClearsOnlyOnExactAck()
    {
        var frequency = Stopwatch.Frequency;
        var liveness = new ZLinkServiceLiveness(0);

        // Transport liveness §3: first probe is due immediately after admission.
        Assert.True(liveness.TryGetProbe(0, out var firstProbe));
        Assert.False(liveness.TryGetProbe(5 * frequency - 1, out _));
        Assert.True(liveness.TryGetProbe(5 * frequency, out var periodic));
        Assert.Equal(firstProbe, periodic);
        Assert.NotEqual(0UL, firstProbe);
        Assert.True(liveness.TryGetProbe(10 * frequency, out var retransmit));
        Assert.Equal(firstProbe, retransmit);
        Assert.False(liveness.Acknowledge(firstProbe + 1, 11 * frequency));
        // Transport liveness §3: a previous-ID ACK is still a received record.
        Assert.Equal(26 * frequency, liveness.DeadlineTimestamp);
        Assert.True(liveness.Acknowledge(firstProbe, 11 * frequency));
        Assert.Equal(26 * frequency, liveness.DeadlineTimestamp);
        Assert.False(liveness.IsExpired(26 * frequency - 1));
        Assert.True(liveness.IsExpired(26 * frequency));

        Assert.True(liveness.TryGetProbe(15 * frequency, out var nextProbe));
        Assert.NotEqual(firstProbe, nextProbe);
    }

    [Fact]
    public async Task ManagedNode_ReadmitsPeerAfterLivenessExpiry()
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(
            context,
            "orders",
            deadlineTimeProvider: time
        );
        var suffix = Guid.NewGuid().ToString("N");
        var localRid = RoutingId.From($"liveness-local-{suffix}");
        var remoteRid = RoutingId.From($"liveness-remote-{suffix}");
        var localEndpoint = $"inproc://liveness-local-{suffix}";
        var remoteEndpoint = $"inproc://liveness-remote-{suffix}";

        local.SetRoutingId(localRid);
        local.SetBind(localEndpoint);
        local.ConnectPeer(remoteEndpoint, remoteRid);

        await using (var firstRemote = new ZLinkManagedMeshNode(context, "orders"))
        {
            firstRemote.SetRoutingId(remoteRid);
            firstRemote.SetBind(remoteEndpoint);
            firstRemote.Start();
            local.Start();

            await WaitUntilAsync(() =>
                local.Status().AdmittedPeerCount == 1 && firstRemote.Status().AdmittedPeerCount == 1
            );
        }

        // Mesh liveness expires after 15 seconds without an acknowledgement.
        // Reusing the same endpoint and RID verifies that the old admission
        // does not make the replacement Hello idempotent forever.
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout);
        local.SignalReceiveOwner();
        await WaitUntilAsync(() => local.Status().AdmittedPeerCount == 0);

        await using var replacement = new ZLinkManagedMeshNode(context, "orders");
        replacement.SetRoutingId(remoteRid);
        replacement.SetBind(remoteEndpoint);
        replacement.ConnectPeer(localEndpoint, localRid);
        replacement.Start();

        await WaitUntilAsync(() =>
            local.Status().AdmittedPeerCount == 1 && replacement.Status().AdmittedPeerCount == 1
        );
    }

    [Fact]
    public async Task ManagedNode_DrainingPeerUpdate_PreservesTargetConnectionFence()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"draining-source-{suffix}");
        var targetRid = RoutingId.From($"draining-target-{suffix}");
        var sourceEndpoint = $"inproc://draining-source-{suffix}";
        var targetEndpoint = $"inproc://draining-target-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.AddChannel("orders");
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel("orders");
        target.Start();
        source.Start();

        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        var targetIntent = Assert.Single(source.Peers()).ConnectionIntentId;

        // Spec 30 §5 requires the selected target to remain admitted and
        // ready while source drain control is published. The target's
        // descriptor update must not reopen the source or replace its peer
        // epoch before command 40 is submitted.
        source.PublishDraining();
        target.SetChannelWeight("orders", 50);

        await WaitUntilAsync(() =>
            source.Status().State == MeshNodeState.Draining
            && source
                .Peers()
                .Any(peer =>
                    peer.ConnectionIntentId == targetIntent
                    && peer.RoutingId == targetRid
                    && peer.State == MeshPeerState.Admitted
                    && peer.DescriptorRevision == target.Status().DescriptorRevision
                )
        );
    }

    [Fact]
    public async Task EntrySpotUsesItsMeshNodeLifecycleAsTheDescriptorFence()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        node.SetRoutingId(RoutingId.From("orders-entry-owner"));

        var entry = Assert.IsType<ZLinkManagedSpot>(node.EntrySpot());
        var lifecycle = node.Status().LifecycleGeneration;

        Assert.NotEqual<ulong>(0, lifecycle);
        Assert.Equal(lifecycle, entry.LifecycleGeneration);
        Assert.Equal(lifecycle, entry.AuthorityOwnerGeneration);
    }

    [Fact]
    public async Task BackendEntrySpotRoutingId_RekeysManagedSpotToDescriptorIdentity()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        node.SetRoutingId(RoutingId.From("orders-entry-owner"));
        await using var backend = new ZLinkBackendSpotNodeWrapper(node);

        var entry = backend.EntrySpot();
        var descriptorEntrySpotId = "orders-entry-00000000-0000-4000-8000-000000000001";

        entry.SetRoutingId(ZLinkSpotId.ToNativeRoutingId(descriptorEntrySpotId));

        var native = node.GetOrCreateSpot(descriptorEntrySpotId, out var created);
        Assert.False(created);
        Assert.Equal(ZLinkSpotId.ToNativeRoutingId(descriptorEntrySpotId), native.RoutingId);
        Assert.Equal(ZLinkSpotId.ToNativeRoutingId(descriptorEntrySpotId), entry.RoutingId);
    }

    [Fact]
    public async Task DispatchPump_RekeysEntrySpotStateWithDescriptorIdentity()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        node.SetRoutingId(RoutingId.From("orders-entry-owner"));
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());

        var previousSpotId = "orders-entry-owner";
        var descriptorEntrySpotId = "orders-entry-00000000-0000-4000-8000-000000000001";
        var state = pump.RegisterSpot(previousSpotId);

        pump.RekeySpot(previousSpotId, descriptorEntrySpotId, state);

        Assert.Same(state, pump.RegisterSpot(descriptorEntrySpotId));
        Assert.NotSame(state, pump.RegisterSpot(previousSpotId));
    }

    [Fact]
    public async Task ManagedNode_AdvertisesTheActualEndpointAssignedForPortZero()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        node.SetRoutingId(RoutingId.From("orders-port-zero"));
        node.SetBind("tcp://127.0.0.1:0");

        node.Start();

        var endpoint = node.Status().LocalEndpoint;
        Assert.StartsWith("tcp://127.0.0.1:", endpoint, StringComparison.Ordinal);
        Assert.False(endpoint.EndsWith(":0", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task ManagedNode_RejectsAdmissionThatDoesNotMatchDiscovery(
        bool mismatchEndpoint,
        bool mismatchSecurityIdentity,
        bool mismatchLifecycleGeneration
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"source-{suffix}");
        var targetRid = RoutingId.From($"target-{suffix}");
        var sourceEndpoint = $"inproc://source-{suffix}";
        var targetEndpoint = $"inproc://target-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        // Cross-language manual ClientServer peers declare only an endpoint;
        // their RID and channel membership arrive in the first admission.
        source.ConnectPeer(targetEndpoint);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        var sourceLifecycleGeneration = source.Status().LifecycleGeneration;
        target.SetPeerExpectation(
            sourceRid,
            mismatchEndpoint ? $"inproc://unexpected-{suffix}" : sourceEndpoint,
            mismatchSecurityIdentity ? "tls:unexpected" : ZLinkServiceSecurityIdentity.Plaintext,
            mismatchLifecycleGeneration
                ? sourceLifecycleGeneration == ulong.MaxValue
                    ? sourceLifecycleGeneration - 1
                    : sourceLifecycleGeneration + 1
                : sourceLifecycleGeneration
        );
        using var monitor = target.OpenMonitor();

        target.Start();
        source.Start();

        await WaitUntilAsync(() => monitor.Status().PeerRejected != 0);
        Assert.Equal(0u, target.Status().AdmittedPeerCount);
    }

    [Fact]
    public async Task AutoConnect_FencesSkippedTarget_AndForgetsItAfterDescriptorRemoval()
    {
        var suffix = Guid.NewGuid().ToString("N");
        var meshName = $"auto-connect-fence-{suffix}";
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var store = new ZLinkProviderLocationRepository(locationProvider);
        var peerOwner = await store.ClaimLiveOwnerAsync(
            $"peer-owner-{suffix}",
            TimeSpan.FromMinutes(1)
        );
        var peerRid = RoutingId.From($"zz-peer-{suffix}");
        const string configuredEndpoint = "tcp://127.0.0.1:0";
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(locationProvider);
            options
                .AddRouteMesh(meshName)
                .SetRoutingIdPrefix($"aa-local-{suffix}")
                .Listen(configuredEndpoint);
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var autoConnect = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var localRid = runtime.PrepareLocationNodeRoutingId();
        Assert.True(
            ZLinkRoutingIdOrder.Instance.Compare(localRid, peerRid) < 0,
            "The local route mesh node must own the dial side for this regression."
        );
        await locations.StartAsync(localRid);
        var autoConnectStarted = false;
        try
        {
            await runtime.StartAsync(CancellationToken.None);
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var spotRuntime = Assert.Single(state.SpotNodes.Values);
            Assert.NotNull(spotRuntime!.StartupState);
            Assert.Equal(localRid, spotRuntime.StartupState!.RoutingId);
            var local = Assert
                .IsType<ZLinkBackendSpotNodeWrapper>(runtime.GetMeshNodeRuntime(meshName).Node)
                .NativeNode;
            var localEndpoint = local.Status().LocalEndpoint;
            Assert.False(locations.IsOwnerAdmissionOpen);
            await autoConnect.StartAsync(state);
            autoConnectStarted = true;
            Assert.True(locations.IsOwnerAdmissionOpen);

            await using var context = Systems.Zlink.Zlink.CreateContext();
            await using var peer = new ZLinkManagedMeshNode(context, meshName);
            peer.SetRoutingId(peerRid);
            peer.SetBind(configuredEndpoint);
            peer.Start();
            var peerEndpoint = peer.Status().LocalEndpoint;
            var firstConnection = peer.ConnectPeer(localEndpoint, localRid);
            await WaitUntilAsync(() =>
                local
                    .Peers()
                    .Any(candidate =>
                        candidate.RoutingId == peerRid && candidate.State == MeshPeerState.Admitted
                    )
            );

            var oldGeneration = peer.Status().LifecycleGeneration;
            var descriptorGeneration =
                oldGeneration == ulong.MaxValue ? oldGeneration - 1 : oldGeneration + 1;
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateMeshNodeAsync(
                        new ZLinkMeshNodeDescriptor(
                            meshName,
                            peerRid,
                            descriptorGeneration,
                            1,
                            peerEndpoint,
                            new Dictionary<string, int>(StringComparer.Ordinal),
                            ZLinkTransportSecurityIdentity.Plaintext,
                            peerOwner.OwnerId,
                            peerOwner.LeaseGeneration,
                            DateTimeOffset.UtcNow
                        )
                        {
                            State = ZLinkFrameworkRuntimeState.Serving,
                        },
                        ZLinkLocationWriteIntent.NewClaim
                    )
                ).Status
            );
            Assert.Equal(
                ZLinkPeerAcquisitionMode.AutoConnect,
                runtime.Registration.SpotNodes[meshName].Router!.AcquisitionMode
            );
            Assert.Contains(
                await provider
                    .GetRequiredService<IZLinkMeshNodeLocationResolver>()
                    .ListLiveMeshNodesAsync(meshName, CancellationToken.None),
                row => row.Rid == peerRid && row.LifecycleGeneration == descriptorGeneration
            );

            await autoConnect.ReconcilePeerAsync(meshName, peerRid, CancellationToken.None);
            Assert.Equal(
                ZLinkRouteMeshTargetClassification.RequiredNotConnected,
                autoConnect.ClassifyRouteMeshTarget(meshName, peerRid)
            );
            Assert.Equal(
                descriptorGeneration,
                local.ObservePeerRoute(peerRid).Expectation?.LifecycleGeneration
            );
            using var monitor = local.OpenMonitor();
            var rejectedBefore = monitor.Status().PeerRejected;
            peer.RemovePeerConnection(firstConnection);
            await WaitUntilAsync(() =>
                !local.Peers().Any(candidate => candidate.RoutingId == peerRid)
            );
            _ = peer.ConnectPeer(localEndpoint, localRid);
            await WaitUntilAsync(() =>
                monitor.Status().PeerRejected != rejectedBefore
                || local
                    .Peers()
                    .Any(candidate =>
                        candidate.RoutingId == peerRid && candidate.State == MeshPeerState.Admitted
                    )
            );

            Assert.True(
                monitor.Status().PeerRejected > rejectedBefore,
                "The discovered lifecycle generation must reject the old inbound peer."
            );
            Assert.Equal(
                descriptorGeneration,
                local.ObservePeerRoute(peerRid).Expectation?.LifecycleGeneration
            );

            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await store.RemoveMeshNodeAsync(
                    new ZLinkMeshNodeDescriptorKey(meshName, peerRid),
                    new ZLinkLocationOwnerToken(peerOwner.OwnerId, peerOwner.LeaseGeneration)
                )
            );
            await autoConnect.ReconcilePeerAsync(meshName, peerRid, CancellationToken.None);
            Assert.Null(local.ObservePeerRoute(peerRid).Expectation);
        }
        finally
        {
            if (autoConnectStarted)
                await autoConnect.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Fact]
    public async Task AutoConnect_ForgetsRemovedTargetThatNeverBecameActive()
    {
        const string meshName = "forgotten-unaccepted-target";
        var time = TimeProvider.System;
        var store = new ZLinkInMemoryLocationStore(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var localRid = RoutingId.From("local");
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        await runtime.StartAsync(localRid);

        var localRow = new ZLinkMeshNodeDescriptor(
            meshName,
            localRid,
            1,
            1,
            "tcp://127.0.0.1:31001",
            new Dictionary<string, int>(StringComparer.Ordinal),
            ZLinkTransportSecurityIdentity.Plaintext,
            string.Empty,
            0,
            DateTimeOffset.UtcNow
        )
        {
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        var localPublication = await runtime.WriteDescriptorAsync(
            localRow,
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, localPublication.Status);

        var peerOwner = await store.ClaimLiveOwnerAsync("peer-owner", TimeSpan.FromMinutes(1));
        var peerRid = RoutingId.From("peer");
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await store.UpdateMeshNodeAsync(
                    localRow with
                    {
                        Rid = peerRid,
                        LifecycleGeneration = 2,
                        Endpoint = "tcp://127.0.0.1:31002",
                        OwnerId = peerOwner.OwnerId,
                        LeaseGeneration = peerOwner.LeaseGeneration,
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var resolver = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        var executor = new ForgetRecordingAutoConnectExecutor();
        var reconciler = new ZLinkAutoConnectReconciler(
            new ZLinkAutoConnectLocal(
                ZLinkLocationAutoConnectType.SpotMesh,
                ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
                ZLinkLocationRole.Spot,
                localRid,
                localRow.Endpoint
            ),
            localRow,
            runtime,
            resolver,
            executor,
            options,
            time,
            initiallyPublished: true,
            initialStoreGeneration: localPublication.Generation
        );

        await reconciler.TickAsync();
        Assert.Empty(reconciler.ActiveTargets);
        Assert.Single(executor.Connected);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(meshName, peerRid),
                new ZLinkLocationOwnerToken(peerOwner.OwnerId, peerOwner.LeaseGeneration)
            )
        );

        await reconciler.TickAsync();

        Assert.Equal(peerRid, Assert.Single(executor.Forgotten).NodeRid);
        Assert.Empty(reconciler.ActiveTargets);
        await reconciler.ShutdownAsync();
    }

    [Fact]
    public async Task ManagedNode_LocalAndTransportOperationsShareOneIdNamespace()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        var nodeRid = RoutingId.From("orders-operation-source");
        node.SetRoutingId(nodeRid);
        var localOperation = node.AllocateOperationId();

        using var requestPart = Message.From(new byte[] { 1 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToNode(
                nodeRid,
                [requestPart],
                out var transportOperation,
                TimeSpan.FromSeconds(1)
            )
        );

        Assert.Equal(localOperation.High, transportOperation.High);
        Assert.Equal(localOperation.Low + 1, transportOperation.Low);
    }

    [Fact]
    public async Task ManagedNode_LocalRequestPublishesOneTerminalCompletion()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        var nodeRid = RoutingId.From("orders-1");
        node.SetRoutingId(nodeRid);

        using var requestPart = Message.From(new byte[] { 1, 2, 3 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToNode(nodeRid, [requestPart], out var operationId, TimeSpan.FromSeconds(1))
        );

        using var ready = new MeshReadyBatch();
        Assert.False(node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait));
        Assert.Equal(1, ready.Count);

        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        var request = received[0];
        Assert.Equal(MeshRecordKind.NodeRequest, request.Kind);

        using var replyPart = Message.From(new byte[] { 4, 5, 6 });
        Assert.Equal(SubmitResult.Ok, request.Reply([replyPart]));
        Assert.Equal(SubmitResult.Ok, request.Reply([replyPart]));

        received.Reset();
        Assert.False(claim.Receive(received, RecvFlags.DontWait));
        claim.Dispose();
        ready.Reset();
        node.DrainReady(MeshReadyDomains.Infrastructure, ready, RecvFlags.DontWait);
        using var completionClaim = ready.TakeClaim(0);
        Assert.True(completionClaim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(1, received.Count);
        Assert.Equal(MeshRecordKind.Completion, received[0].Kind);
        Assert.Equal(operationId, received[0].OperationId);
        Assert.Equal((int)RequestResult.Ok, received[0].TerminalResult);
        Assert.False(completionClaim.Receive(received, RecvFlags.DontWait));
    }

    [Fact]
    public async Task ManagedNode_RegisteredTerminal_ReachesDispatcherWithoutHostMailboxDrain()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "direct-completion");
        var rid = RoutingId.From("direct-completion");
        node.SetRoutingId(rid);
        var table = new ZLinkMeshCompletionTable();
        node.SetCompletionHandlerCore(table.TryComplete);
        using var payload = Message.From(new byte[] { 1 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToNode(rid, [payload], out var operationId, TimeSpan.FromSeconds(3))
        );
        var completed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            table.Register(
                operationId,
                (record, parts) =>
                {
                    try
                    {
                        Assert.True(ZLinkCompletionDispatcher.IsCurrentExecution);
                        Assert.Equal(operationId, record.OperationId);
                        Assert.Equal((int)RequestResult.Ok, record.TerminalResult);
                        completed.TrySetResult();
                    }
                    catch (Exception exception)
                    {
                        completed.TrySetException(exception);
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(parts);
                    }
                }
            )
        );
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(SubmitResult.Ok, received[0].Reply([payload]));
        await completed.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await table.CompletionDrained;
        ready.Reset();
        node.DrainReady(MeshReadyDomains.Infrastructure, ready, RecvFlags.DontWait);
        Assert.Equal(0, ready.Count);
    }

    [Fact]
    public async Task ManagedNode_Status_RemainsReadable_DuringConcurrentQueueDrain()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "orders");
        var nodeRid = RoutingId.From("orders-status-race");
        node.SetRoutingId(nodeRid);
        using var stop = new CancellationTokenSource();
        Exception? statusFailure = null;

        var drainTask = Task.Run(async () =>
        {
            using var ready = new MeshReadyBatch();
            using var received = new MeshReceiveBatch();
            while (!stop.IsCancellationRequested || node.Status().PendingBytes != 0)
            {
                ready.Reset();
                node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
                for (var index = 0; index < ready.Count; index++)
                {
                    using var claim = ready.TakeClaim(index);
                    received.Reset();
                    claim.Receive(received, RecvFlags.DontWait);
                }
                await Task.Yield();
            }
        });
        var statusTask = Task.Run(() =>
        {
            try
            {
                for (var index = 0; index < 10_000; index++)
                    _ = node.Status();
            }
            catch (Exception exception)
            {
                statusFailure = exception;
            }
        });

        for (var index = 0; index < 2_000; index++)
        {
            using var part = Message.From(new byte[] { 1, 2, 3, 4 });
            Assert.Equal(SubmitResult.Ok, node.SendToNode(nodeRid, [part]));
        }

        await statusTask;
        stop.Cancel();
        await drainTask;

        Assert.Null(statusFailure);
        Assert.Equal(0UL, node.Status().PendingBytes);
    }

    [Theory]
    [InlineData(false, 4)]
    [InlineData(true, 4)]
    [InlineData(true, 17 * 1024 * 1024)]
    public async Task ManagedNodes_RemoteNodeAndChannelRequestsUseNativeReplyCompletion(
        bool channelRequest,
        int payloadLength
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"request-source-{suffix}");
        var targetRid = RoutingId.From($"request-target-{suffix}");
        var sourceEndpoint = $"inproc://request-source-{suffix}";
        var targetEndpoint = $"inproc://request-target-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        if (channelRequest)
            target.AddChannel("worker");
        target.Start();
        source.Start();

        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var requestPayload = Enumerable
            .Range(0, payloadLength)
            .Select(static index => checked((byte)(index % 251)))
            .ToArray();
        using var requestPart = Message.From(requestPayload);
        var timeline = new FailureTimeline(
            "submitStarted",
            "submitReturned",
            "requestReady",
            "requestReceived",
            "replyStarted",
            "replyReturned",
            "completionReady",
            "completionReceived"
        );
        try
        {
            MeshOperationId operationId;
            timeline.Mark("submitStarted");
            var submit = channelRequest
                ? source
                    .EntrySpot()
                    .RequestToChannel(
                        "worker",
                        [requestPart],
                        out operationId,
                        TimeSpan.FromSeconds(3)
                    )
                : source.RequestToNode(
                    targetRid,
                    [requestPart],
                    out operationId,
                    TimeSpan.FromSeconds(3)
                );
            timeline.Mark("submitReturned");
            Assert.Equal(SubmitResult.Ok, submit);

            using var targetReady = new MeshReadyBatch();
            await WaitUntilAsync(() =>
            {
                targetReady.Reset();
                target.DrainReady(MeshReadyDomains.Application, targetReady, RecvFlags.DontWait);
                return targetReady.Count == 1;
            });
            timeline.Mark("requestReady");
            using var targetClaim = targetReady.TakeClaim(0);
            using var targetBatch = new MeshReceiveBatch();
            Assert.True(targetClaim.Receive(targetBatch, RecvFlags.DontWait));
            timeline.Mark("requestReceived");
            Assert.Equal(1, targetBatch.Count);
            var request = targetBatch[0];
            Assert.Equal(
                channelRequest ? MeshRecordKind.ChannelRequest : MeshRecordKind.NodeRequest,
                request.Kind
            );
            Assert.Equal(
                channelRequest ? MeshOperationKind.ChannelRequest : MeshOperationKind.NodeRequest,
                request.OperationKind
            );
            Assert.Equal(sourceRid, request.SourceNodeRid);
            Assert.Equal(operationId.Low, request.OperationId.Low);
            Assert.Equal(channelRequest ? "worker" : null, request.ChannelName);
            var receivedRequestParts = targetBatch.RetainMessage(0);
            try
            {
                Assert.Single(receivedRequestParts);
                Assert.Equal(requestPayload, receivedRequestParts[0].ToArray());
            }
            finally
            {
                foreach (var part in receivedRequestParts)
                    part.Dispose();
            }

            using var replyPart = Message.From(new byte[] { 9, 8, 7 });
            timeline.Mark("replyStarted");
            var replySubmit = request.Reply([replyPart]);
            timeline.Mark("replyReturned");
            Assert.Equal(SubmitResult.Ok, replySubmit);
            Assert.Equal(SubmitResult.InvalidState, request.Reply([replyPart]));

            using var sourceReady = new MeshReadyBatch();
            await WaitUntilAsync(() =>
            {
                sourceReady.Reset();
                source.DrainReady(MeshReadyDomains.Infrastructure, sourceReady, RecvFlags.DontWait);
                return sourceReady.Count == 1;
            });
            timeline.Mark("completionReady");
            using var sourceClaim = sourceReady.TakeClaim(0);
            using var sourceBatch = new MeshReceiveBatch();
            Assert.True(sourceClaim.Receive(sourceBatch, RecvFlags.DontWait));
            timeline.Mark("completionReceived");
            Assert.Equal(1, sourceBatch.Count);
            var completion = sourceBatch[0];
            Assert.Equal(MeshRecordKind.Completion, completion.Kind);
            Assert.Equal(operationId, completion.OperationId);
            Assert.Equal(
                channelRequest ? MeshOperationKind.ChannelRequest : MeshOperationKind.NodeRequest,
                completion.OperationKind
            );
            Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
            Assert.Equal(0, completion.FailureErrno);
            var receivedReplyParts = sourceBatch.RetainMessage(0);
            try
            {
                Assert.Single(receivedReplyParts);
                Assert.Equal(new byte[] { 9, 8, 7 }, receivedReplyParts[0].ToArray());
            }
            finally
            {
                foreach (var part in receivedReplyParts)
                    part.Dispose();
            }
            sourceBatch.Reset();
            Assert.False(sourceClaim.Receive(sourceBatch, RecvFlags.DontWait));
        }
        catch (Exception error) when (FailureTimeline.IsTimingFailure(error))
        {
            throw timeline.Rethrow(error);
        }
    }

    [Fact]
    public async Task ManagedNode_DirectChannelRequest_WaitsForInboundTargetAdmission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"channel-wait-source-{suffix}");
        var targetRid = RoutingId.From($"channel-wait-target-{suffix}");
        var sourceEndpoint = $"inproc://channel-wait-source-{suffix}";
        var targetEndpoint = $"inproc://channel-wait-target-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        source.Start();

        using var requestPart = Message.From(new byte[] { 1, 2, 3 });
        var request = source
            .RequestToChannelDirectAsync(
                "source",
                "worker",
                [requestPart],
                SendFlags.None,
                null,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            )
            .AsTask();

        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel("worker");
        target.Start();

        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            ready.Reset();
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count == 1;
        });
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.ChannelRequest, received[0].Kind);
        using var replyPart = Message.From(new byte[] { 9, 8, 7 });
        Assert.Equal(SubmitResult.Ok, received[0].Reply([replyPart]));

        using var reply = await request;
        Assert.Equal(1, reply.PartCount);
        Assert.Equal(
            new byte[] { 9, 8, 7 },
            reply.ApplicationPayloadView!.Value.GetSpan(0).ToArray()
        );
    }

    [Fact]
    public async Task ManagedNode_DirectChannelRequest_WithoutTarget_IsNotFound()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetRoutingId(RoutingId.From($"channel-timeout-source-{suffix}"));
        source.SetBind($"inproc://channel-timeout-source-{suffix}");
        source.Start();

        using var requestPart = Message.From(new byte[] { 1 });
        var error = await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
            await source.RequestToChannelDirectAsync(
                "source",
                "worker",
                [requestPart],
                SendFlags.None,
                null,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            )
        );

        Assert.Equal(ZlinkSubmitException.ErrorCode.NotFound, error.Result);
    }

    [Fact]
    public async Task AutoConnect_Cleans_Connecting_Peer_And_Preserves_Admitted_Peer()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var local = new ZLinkManagedMeshNode(context, "auto-cleanup");
        await using var remote = new ZLinkManagedMeshNode(context, "auto-cleanup");
        await using var localBackend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        var localRid = RoutingId.From($"auto-cleanup-local-{suffix}");
        var remoteRid = RoutingId.From($"auto-cleanup-remote-{suffix}");
        var staleRid = RoutingId.From($"auto-cleanup-stale-{suffix}");
        var localEndpoint = $"inproc://auto-cleanup-local-{suffix}";
        var remoteEndpoint = $"inproc://auto-cleanup-remote-{suffix}";
        var staleEndpoint = $"inproc://auto-cleanup-stale-{suffix}";

        local.SetRoutingId(localRid);
        local.SetBind(localEndpoint);
        local.ConnectPeer(remoteEndpoint, remoteRid);
        local.ConnectPeer(staleEndpoint, staleRid);
        remote.SetRoutingId(remoteRid);
        remote.SetBind(remoteEndpoint);
        remote.Start();
        local.Start();

        // Both connect intents start Connecting. The unbound stale intent fails
        // its connection and is not continuously retried (07-channel-topology
        // §6: an excluded pair "isn't continuously retried"), so it is reaped
        // rather than kept alongside the admitted peer — the Connecting and
        // Admitted states never coexist in one snapshot. Capture and disconnect
        // the connecting stale peer synchronously (it is present at startup),
        // then confirm the remote peer reaches Admitted on its own.
        var stale = Assert.Single(local.Peers(), peer => peer.RoutingId == staleRid);
        Assert.Equal(MeshPeerState.Connecting, stale.State);

        Assert.True(
            localBackend.DisconnectPeerBeforeAdmission(
                stale.RoutingId,
                stale.Endpoint,
                stale.LifecycleGeneration
            )
        );

        Assert.DoesNotContain(
            local.Peers(),
            peer => peer.ConnectionIntentId == stale.ConnectionIntentId
        );

        await WaitUntilAsync(() =>
            local
                .Peers()
                .Any(peer => peer.RoutingId == remoteRid && peer.State == MeshPeerState.Admitted)
        );

        var retained = Assert.Single(local.Peers(), peer => peer.RoutingId == remoteRid);
        Assert.Equal(MeshPeerState.Admitted, retained.State);
        Assert.False(
            localBackend.DisconnectPeerBeforeAdmission(
                retained.RoutingId,
                retained.Endpoint,
                retained.LifecycleGeneration
            )
        );
        Assert.Contains(
            local.Peers(),
            peer =>
                peer.ConnectionIntentId == retained.ConnectionIntentId
                && peer.State == MeshPeerState.Admitted
        );
    }

    [Fact]
    public async Task AutoConnect_Stale_SameEndpoint_Cleanup_Preserves_Replacement_Transport()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "auto-replacement");
        await using var remote = new ZLinkManagedMeshNode(context, "auto-replacement");
        await using var localBackend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        var localRid = RoutingId.From($"auto-replacement-local-{suffix}");
        var oldRid = RoutingId.From($"auto-replacement-old-{suffix}");
        var replacementRid = RoutingId.From($"auto-replacement-new-{suffix}");
        var localEndpoint = $"inproc://auto-replacement-local-{suffix}";
        var remoteEndpoint = $"inproc://auto-replacement-remote-{suffix}";

        local.SetRoutingId(localRid);
        local.SetBind(localEndpoint);
        Assert.True(
            local.TryConnectPeerAuto(oldRid, remoteEndpoint, ZLinkServiceSecurityIdentity.Plaintext)
        );
        var oldIntent = Assert.Single(local.Peers()).ConnectionIntentId;
        Assert.True(
            local.TryConnectPeerAuto(
                replacementRid,
                remoteEndpoint,
                ZLinkServiceSecurityIdentity.Plaintext
            )
        );
        var replacementIntent = Assert.Single(local.Peers()).ConnectionIntentId;
        local.Start();

        Assert.NotEqual(oldIntent, replacementIntent);
        Assert.DoesNotContain(local.Peers(), peer => peer.ConnectionIntentId == oldIntent);
        Assert.Contains(
            local.Peers(),
            peer =>
                peer.ConnectionIntentId == replacementIntent
                && peer.State == MeshPeerState.Connecting
        );

        Assert.True(
            localBackend.DisconnectPeerBeforeAdmission(
                oldRid,
                remoteEndpoint,
                lifecycleGeneration: 0
            )
        );

        Assert.DoesNotContain(local.Peers(), peer => peer.ConnectionIntentId == oldIntent);
        Assert.Contains(
            local.Peers(),
            peer =>
                peer.ConnectionIntentId == replacementIntent
                && peer.State == MeshPeerState.Connecting
        );

        remote.SetRoutingId(replacementRid);
        remote.SetBind(remoteEndpoint);
        remote.Start();

        await WaitUntilAsync(() =>
            local
                .Peers()
                .Any(peer =>
                    peer.RoutingId == replacementRid && peer.State == MeshPeerState.Admitted
                )
            && remote
                .Peers()
                .Any(peer => peer.RoutingId == localRid && peer.State == MeshPeerState.Admitted)
        );
    }

    [Fact]
    public async Task AutoConnect_Preserves_Manual_Intent_For_The_Same_Rid()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "manual-intent");
        var peerRid = RoutingId.From("peer");
        var manualIntent = local.ConnectPeer("inproc://manual", peerRid);

        Assert.False(
            local.TryConnectPeerAuto(
                peerRid,
                "inproc://discovered",
                ZLinkServiceSecurityIdentity.Plaintext,
                expectedLifecycleGeneration: 7
            )
        );
        Assert.Equal(manualIntent, Assert.Single(local.Peers()).ConnectionIntentId);
        Assert.Null(local.ObservePeerRoute(peerRid).Expectation);

        local.RemovePeerConnection(manualIntent);

        Assert.True(
            local.TryConnectPeerAuto(
                peerRid,
                "inproc://discovered",
                ZLinkServiceSecurityIdentity.Plaintext,
                expectedLifecycleGeneration: 7
            )
        );
        Assert.NotEqual(manualIntent, Assert.Single(local.Peers()).ConnectionIntentId);
        Assert.Null(local.ObservePeerRoute(peerRid).Expectation);
    }

    [Fact]
    public void Liveness_ReceiveRenewsDeadline_OnlySilenceExpires()
    {
        var time = new ControllableTimeProvider();
        var liveness = new ZLinkServiceLiveness(time.GetTimestamp(), time);
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout - TimeSpan.FromSeconds(1));
        Assert.False(liveness.IsExpired(time.GetTimestamp()));
        liveness.RecordReceived();
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        Assert.False(liveness.IsExpired(time.GetTimestamp()));
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout - TimeSpan.FromSeconds(1));
        Assert.True(liveness.IsExpired(time.GetTimestamp()));
    }

    [Fact]
    public async Task InboundLivenessExpiry_UpdatesNodeReadiness()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "inbound-expiry");
        await using var target = new ZLinkManagedMeshNode(context, "inbound-expiry");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"expiry-source-{suffix}");
        source.SetRoutingId(sourceRid);
        source.SetBind("tcp://127.0.0.1:0");
        target.SetRoutingId(RoutingId.From($"expiry-target-{suffix}"));
        target.SetBind("tcp://127.0.0.1:0");
        source.Start();
        target.Start();
        source.ConnectPeer(target.Status().LocalEndpoint, target.RoutingId);
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);

        Assert.Equal(MeshNodeState.Ready, target.Status().State);
        await source.DisposeAsync();
        // With the sender closed, no new receive can renew the admitted deadline.
        // Use the same clock-driven infrastructure tick as the liveness close tests.
        var expiryTimestamp =
            Stopwatch.GetTimestamp()
            + (long)(ZLinkServiceLiveness.PeerTimeout.TotalSeconds * Stopwatch.Frequency);
        target.ProcessInfrastructure(expiryTimestamp);

        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 0);
        Assert.Equal(MeshNodeState.Started, target.Status().State);
    }

    [Fact]
    public async Task RemovingOneOfTwoRidIntents_DoesNotEndPeerLifetime()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "shared-rid-intents");
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"shared-peer-{suffix}");
        var first = node.ConnectPeer($"inproc://shared-first-{suffix}", peerRid);
        var second = node.ConnectPeer($"inproc://shared-second-{suffix}", peerRid);
        var ended = new List<RoutingId>();
        node.PeerConnectionIntentRemoved += removed => () => ended.Add(removed);

        node.RemovePeerConnection(first);
        Assert.Empty(ended);
        Assert.Contains(node.Peers(), peer => peer.ConnectionIntentId == second);

        node.RemovePeerConnection(second);
        Assert.Equal(peerRid, Assert.Single(ended));
    }

    [Fact]
    public async Task DisconnectedKnownChannel_RemainsUnavailableWhileIntentExists()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "reconnecting-channel");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetRoutingId(RoutingId.From($"reconnecting-source-{suffix}"));
        source.SetBind("tcp://127.0.0.1:0");
        source.Start();

        var targetRid = RoutingId.From($"reconnecting-target-{suffix}");
        var target = new ZLinkManagedMeshNode(context, "reconnecting-channel");
        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:0");
        target.AddChannel("worker");
        target.Start();
        source.ConnectPeer(target.Status().LocalEndpoint, targetRid);
        await WaitUntilAsync(() =>
            source
                .Peers()
                .Any(peer => peer.RoutingId == targetRid && peer.State == MeshPeerState.Admitted)
        );

        await target.DisposeAsync();
        await WaitUntilAsync(() =>
            source
                .Peers()
                .Any(peer => peer.RoutingId == targetRid && peer.State == MeshPeerState.Connecting)
        );
        Assert.Single(source.Peers(), peer => peer.RoutingId == targetRid);

        using var requestPart = Message.From(new byte[] { 1 });
        var error = await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
            await source.RequestToChannelDirectAsync(
                "source",
                "worker",
                [requestPart],
                SendFlags.None,
                null,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            )
        );
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, error.Result);
    }

    [Fact]
    public async Task ReleasedOldLifetime_PreservesPendingIntentAtSameEndpoint()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "pending-same-endpoint");
        await using var backend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"pending-same-{suffix}");
        var endpoint = $"inproc://pending-same-{suffix}";
        local.SetRoutingId(RoutingId.From($"pending-local-{suffix}"));
        local.SetBind("tcp://127.0.0.1:0");
        local.Start();

        backend.ConnectPeer(peerRid, endpoint, ZLinkServiceSecurityIdentity.Plaintext);
        var pending = Assert.Single(local.Peers());

        backend.DisconnectPeerLifetime(peerRid, endpoint, 7);

        Assert.Contains(
            local.Peers(),
            peer => peer.ConnectionIntentId == pending.ConnectionIntentId
        );
    }

    [Fact]
    public async Task ReleasedPeerLifetime_PreservesPendingIntentAtOtherEndpoint()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "pending-replacement");
        await using var backend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"pending-replacement-{suffix}");
        var newEndpoint = $"inproc://pending-new-{suffix}";
        local.SetRoutingId(RoutingId.From($"pending-local-{suffix}"));
        local.SetBind("tcp://127.0.0.1:0");
        local.Start();
        await using var previous = new ZLinkManagedMeshNode(context, "pending-replacement");
        previous.SetRoutingId(peerRid);
        previous.SetBind("tcp://127.0.0.1:0");
        previous.Start();
        var oldEndpoint = previous.Status().LocalEndpoint;

        backend.ConnectPeer(peerRid, oldEndpoint, ZLinkServiceSecurityIdentity.Plaintext);
        await WaitUntilAsync(() => local.Status().AdmittedPeerCount == 1);
        var lifecycle = Assert.Single(local.Peers()).LifecycleGeneration;
        backend.ConnectPeer(peerRid, newEndpoint, ZLinkServiceSecurityIdentity.Plaintext);
        var pending = Assert.Single(local.Peers(), peer => peer.Endpoint == newEndpoint);

        backend.DisconnectPeerLifetime(peerRid, oldEndpoint, lifecycle);

        await WaitUntilAsync(() => local.Peers().All(peer => peer.Endpoint != oldEndpoint));
        Assert.DoesNotContain(local.Peers(), peer => peer.Endpoint == oldEndpoint);
        Assert.Contains(
            local.Peers(),
            peer => peer.ConnectionIntentId == pending.ConnectionIntentId
        );
    }

    [Fact]
    public async Task ReleasedPeerLifetime_RemovesEndpointRegistrationBeforeNewRid()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "replacement-registration");
        await using var backend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        local.SetRoutingId(RoutingId.From($"registration-local-{suffix}"));
        local.SetBind("tcp://127.0.0.1:0");
        local.Start();

        var firstRid = RoutingId.From($"registration-first-{suffix}");
        var first = new ZLinkManagedMeshNode(context, "replacement-registration");
        first.SetRoutingId(firstRid);
        first.SetBind("tcp://127.0.0.1:0");
        first.Start();
        var endpoint = first.Status().LocalEndpoint;
        backend.ConnectPeer(firstRid, endpoint, ZLinkServiceSecurityIdentity.Plaintext);
        await WaitUntilAsync(() => local.Status().AdmittedPeerCount == 1);
        var lifecycle = Assert.Single(local.Peers()).LifecycleGeneration;

        backend.DisconnectPeerLifetime(firstRid, endpoint, lifecycle);
        await first.DisposeAsync();
        await using var replacement = new ZLinkManagedMeshNode(context, "replacement-registration");
        var replacementRid = RoutingId.From($"registration-second-{suffix}");
        replacement.SetRoutingId(replacementRid);
        replacement.SetBind(endpoint);
        replacement.Start();
        backend.ConnectPeer(replacementRid, endpoint, ZLinkServiceSecurityIdentity.Plaintext);
        await WaitUntilAsync(() =>
            local
                .Peers()
                .Any(peer =>
                    peer.RoutingId == replacementRid && peer.State == MeshPeerState.Admitted
                )
        );
        Assert.DoesNotContain(local.Peers(), peer => peer.RoutingId == firstRid);
    }

    [Fact]
    public async Task ManagedNode_Tcp_SameEndpoint_Replacement_RemainsAdmitted_Across_Repeated_Lifecycles()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var local = new ZLinkManagedMeshNode(context, "tcp-replacement");
        await using var localBackend = new ZLinkBackendSpotNodeWrapper(local);
        var suffix = Guid.NewGuid().ToString("N");
        var localRid = RoutingId.From($"tcp-replacement-local-{suffix}");
        var remoteEndpoint = string.Empty;
        ZLinkManagedMeshNode? remote = null;

        local.SetRoutingId(localRid);
        local.SetBind("tcp://127.0.0.1:0");
        local.Start();

        try
        {
            for (var generation = 0; generation < 3; generation++)
            {
                if (remote is not null)
                {
                    // The auto-connect owner removes the old intent before it
                    // installs the new RID at the same endpoint.
                    localBackend.DisconnectPeer(remoteEndpoint);
                    await WaitUntilAsync(() =>
                        !local
                            .Peers()
                            .Any(peer =>
                                string.Equals(
                                    peer.Endpoint,
                                    remoteEndpoint,
                                    StringComparison.Ordinal
                                )
                            )
                    );
                    await remote.DisposeAsync();
                    remote = null;
                }

                var remoteRid = RoutingId.From($"tcp-replacement-remote-{generation}-{suffix}");
                remote = new ZLinkManagedMeshNode(context, "tcp-replacement");
                remote.SetRoutingId(remoteRid);
                remote.SetBind(generation == 0 ? "tcp://127.0.0.1:0" : remoteEndpoint);
                remote.Start();
                remoteEndpoint = remote.Status().LocalEndpoint;

                localBackend.ConnectPeer(
                    remoteRid,
                    remoteEndpoint,
                    ZLinkServiceSecurityIdentity.Plaintext
                );

                var expectedRid = remoteRid;
                await WaitUntilAsync(() =>
                    local
                        .Peers()
                        .Any(peer =>
                            peer.RoutingId == expectedRid && peer.State == MeshPeerState.Admitted
                        )
                    && remote!
                        .Peers()
                        .Any(peer =>
                            peer.RoutingId == localRid && peer.State == MeshPeerState.Admitted
                        )
                );
            }
        }
        finally
        {
            if (remote is not null)
                await remote.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ManagedNodes_RemoteSpotAndActorRequestsRequireOneNativeReplyCompletion(
        bool actorRequest
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "objects");
        await using var target = new ZLinkManagedMeshNode(context, "objects");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"stateful-source-{suffix}");
        var targetRid = RoutingId.From($"stateful-target-{suffix}");
        var sourceEndpoint = $"inproc://stateful-source-{suffix}";
        var targetEndpoint = $"inproc://stateful-target-{suffix}";
        source.SetRoutingId(sourceRid);
        source.ConnectPeer(targetEndpoint, targetRid);
        source.SetBind(sourceEndpoint);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        source.SetLocalOwnerLeaseGeneration(17);
        target.SetLocalOwnerLeaseGeneration(17);

        var actor = target.CreateActor($"actor-{suffix}");
        var spot = (ZLinkManagedSpot)target.GetOrCreateSpot($"spot-{suffix}", out _);
        Assert.True(target.TryGetActorAuthority(actor, out var actorAuthority, out var actorLease));
        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            actorAuthority,
            actorLease
        );
        source.ObserveSpotAuthority(
            targetRid,
            spot.SpotId,
            spot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            spot.AuthorityOwnerGeneration,
            17
        );
        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        using var requestPart = Message.From(new byte[] { 3, 1, 4, 1, 5 });
        MeshOperationId operationId;
        var submit = actorRequest
            ? source.RequestToActor(actor, [requestPart], out operationId, TimeSpan.FromSeconds(3))
            : source
                .EntrySpot()
                .RequestToSpot(
                    targetRid,
                    spot.SpotId,
                    spot.LifecycleGeneration,
                    [requestPart],
                    out operationId,
                    TimeSpan.FromSeconds(3)
                );
        Assert.Equal(SubmitResult.Ok, submit);

        using var targetReady = new MeshReadyBatch();
        var requestReadyIndex = -1;
        await WaitUntilAsync(() =>
        {
            targetReady.Reset();
            target.DrainReady(MeshReadyDomains.Application, targetReady, RecvFlags.DontWait);
            requestReadyIndex = Enumerable
                .Range(0, targetReady.Count)
                .FirstOrDefault(
                    index =>
                        actorRequest
                            ? targetReady[index].OwnerKind == MeshOwnerKind.Actor
                            : targetReady[index].OwnerKind == MeshOwnerKind.Spot
                                && targetReady[index].SpotId == spot.SpotId,
                    -1
                );
            return requestReadyIndex >= 0;
        });
        using var targetClaim = targetReady.TakeClaim(requestReadyIndex);
        using var targetBatch = new MeshReceiveBatch();
        Assert.True(targetClaim.Receive(targetBatch, RecvFlags.DontWait));
        var request = Assert.Single(
            Enumerable.Range(0, targetBatch.Count).Select(index => targetBatch[index])
        );
        Assert.Equal(
            actorRequest ? MeshRecordKind.ActorRequest : MeshRecordKind.SpotRequest,
            request.Kind
        );
        Assert.Equal(operationId, request.OperationId);
        Assert.Equal(operationId.Low, request.ReplyRouteId);

        using var replyPart = Message.From(new byte[] { 9, 2, 6, 5 });
        Assert.Equal(SubmitResult.Ok, request.Reply([replyPart]));
        // A native request window accepts one terminal reply only.
        Assert.Equal(SubmitResult.InvalidState, request.Reply([replyPart]));

        using var sourceReady = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            sourceReady.Reset();
            source.DrainReady(MeshReadyDomains.Infrastructure, sourceReady, RecvFlags.DontWait);
            return sourceReady.Count == 1;
        });
        using var sourceClaim = sourceReady.TakeClaim(0);
        using var sourceBatch = new MeshReceiveBatch();
        Assert.True(sourceClaim.Receive(sourceBatch, RecvFlags.DontWait));
        var completion = Assert.Single(
            Enumerable.Range(0, sourceBatch.Count).Select(index => sourceBatch[index])
        );
        Assert.Equal(MeshRecordKind.Completion, completion.Kind);
        Assert.Equal(operationId, completion.OperationId);
        Assert.Equal(
            actorRequest ? MeshOperationKind.ActorRequest : MeshOperationKind.SpotRequest,
            completion.OperationKind
        );
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(0, completion.FailureErrno);
        var retainedReply = sourceBatch.RetainMessage(0);
        try
        {
            Assert.Equal(new byte[] { 9, 2, 6, 5 }, Assert.Single(retainedReply).ToArray());
        }
        finally
        {
            foreach (var part in retainedReply)
                part.Dispose();
        }
        sourceBatch.Reset();
        Assert.False(sourceClaim.Receive(sourceBatch, RecvFlags.DontWait));
    }

    [Fact]
    public async Task MessageFollowAsyncAdmission_UsesOrdinaryEnvelopeOwnership()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "message-follow");
        await using var target = new ZLinkManagedMeshNode(context, "message-follow");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"message-follow-source-{suffix}");
        var targetRid = RoutingId.From($"message-follow-target-{suffix}");
        var sourceEndpoint = $"inproc://message-follow-source-{suffix}";
        var targetEndpoint = $"inproc://message-follow-target-{suffix}";
        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        source.SetLocalOwnerLeaseGeneration(17);
        target.SetLocalOwnerLeaseGeneration(17);
        var sourceSpot = (ZLinkManagedSpot)source.EntrySpot();
        var targetSpot = (ZLinkManagedSpot)
            target.GetOrCreateSpot($"message-follow-spot-{suffix}", out _);
        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        using var first = Message.From("first");
        using var second = Message.From("second");
        var operationId = new MeshOperationId(41, 146);
        await source.MessageFollowSendToSpotAsync(
            sourceSpot.SpotId,
            targetRid,
            targetSpot.SpotId,
            targetSpot.LifecycleGeneration,
            operationId,
            target.Status().LifecycleGeneration,
            targetSpot.AuthorityOwnerGeneration,
            ownerLeaseGeneration: 17,
            messageFollowHopCount: 1,
            [first, second],
            metadata: default,
            CancellationToken.None
        );

        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            ready.Reset();
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count == 1;
        });
        using (var claim = ready.TakeClaim(0))
        using (var received = new MeshReceiveBatch())
        {
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            var record = Assert.Single(
                Enumerable.Range(0, received.Count).Select(index => received[index])
            );
            Assert.Equal(MeshRecordKind.SpotSend, record.Kind);
            Assert.Equal(operationId, record.OperationId);
            Assert.Equal(2, record.PartCount);
            var retained = received.RetainMessage(0);
            try
            {
                Assert.Equal("first", retained[0].GetString());
                Assert.Equal("second", retained[1].GetString());
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(retained);
            }
            var held = context.GetCoreHwmBudgetSnapshot();
            Assert.Equal(0UL, held.OutstandingApplicationLeaseCount);
        }

        var released = context.GetCoreHwmBudgetSnapshot();
        Assert.Equal(0UL, released.OutstandingApplicationLeaseCount);
    }

    [Fact]
    public async Task ManagedNodes_AdmitAndRouteChannelOverRawRouter()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var sourceRid = RoutingId.From("orders-source");
        var targetRid = RoutingId.From("orders-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://orders-source-{suffix}";
        var targetEndpoint = $"inproc://orders-target-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel("worker");
        target.Start();
        source.Start();

        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        using var payload = Message.From(new byte[] { 7, 8, 9 });
        Assert.Equal(SubmitResult.Ok, source.EntrySpot().SendToChannel("worker", [payload]));

        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            ready.Reset();
            target.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
            return ready.Count == 1;
        });

        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.ChannelSend, received[0].Kind);
        Assert.Equal("worker", received[0].ChannelName);
        Assert.Equal(sourceRid, received[0].SourceNodeRid);
    }

    [Fact]
    public async Task RawRouterPort_EnforcesLifecycleAndPreservesMultipartOwnership()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        var suffix = Guid.NewGuid().ToString("N");
        var endpoint = $"inproc://raw-port-{suffix}";
        var senderRid = RoutingId.From("raw-sender");
        var receiverRid = RoutingId.From("raw-receiver");
        using var sender = new ZLinkRawRouterServicePort(context, senderRid, endpoint + "-sender");
        using var receiver = new ZLinkRawRouterServicePort(context, receiverRid, endpoint);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            sender.SendAsync(receiverRid, new ReadOnlyMemory<byte>[] { new byte[] { 1 } })
        );

        receiver.Start();
        sender.Start();
        sender.Connect(endpoint, receiverRid);

        var payload = new ReadOnlyMemory<byte>[] { new byte[] { 1, 2, 3 }, new byte[] { 4, 5 } };
        await sender.SendAsync(receiverRid, payload);

        ZLinkRawRouterEnvelope? envelope = null;
        Assert.True(
            SpinWait.SpinUntil(() => receiver.TryReceive(out envelope), TimeSpan.FromSeconds(5))
        );
        var receivedEnvelope = Assert.IsType<ZLinkRawRouterEnvelope>(envelope);
        using (receivedEnvelope)
        {
            Assert.Equal(senderRid, receivedEnvelope.SourceRoutingId);
            Assert.Equal(2, receivedEnvelope.Parts.Count);
            Assert.Equal(new byte[] { 1, 2, 3 }, receivedEnvelope.Parts[0].ToArray());
            Assert.Equal(new byte[] { 4, 5 }, receivedEnvelope.Parts[1].ToArray());
        }

        var requestTask = sender.RequestAsync(
            receiverRid,
            new ReadOnlyMemory<byte>[] { new byte[] { 9, 8 } },
            TimeSpan.FromSeconds(3)
        );
        envelope = null;
        Assert.True(
            SpinWait.SpinUntil(() => receiver.TryReceive(out envelope), TimeSpan.FromSeconds(5))
        );
        var requestEnvelope = Assert.IsType<ZLinkRawRouterEnvelope>(envelope);
        using (requestEnvelope)
        {
            Assert.True(requestEnvelope.CanReply);
            requestEnvelope.Reply(new ReadOnlyMemory<byte>[] { new byte[] { 7, 6, 5 } });
        }
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    sender.TryReceive(out var unexpected);
                    unexpected?.Dispose();
                    return requestTask.IsCompleted;
                },
                TimeSpan.FromSeconds(5)
            )
        );
        using var reply = await requestTask;
        Assert.Equal(new byte[] { 7, 6, 5 }, Assert.Single(reply.Parts).ToArray());

        sender.Dispose();
        Assert.Throws<ObjectDisposedException>(() => sender.TryReceive(out _));
    }

    [Fact]
    public async Task Manual_Object_Client_Pair_Without_Server_Channel_Ends_As_NotRequired()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var left = new ZLinkManagedMeshNode(context, "orders");
        await using var right = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var leftEndpoint = $"inproc://orders-client-left-{suffix}";
        var rightEndpoint = $"inproc://orders-client-right-{suffix}";

        left.SetRoutingId(RoutingId.From("orders-client-left"));
        left.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        left.SetBind(leftEndpoint);
        left.ConnectPeer(rightEndpoint, RoutingId.From("orders-client-right"));
        right.SetRoutingId(RoutingId.From("orders-client-right"));
        right.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        right.SetBind(rightEndpoint);
        // One manual connection is sufficient to classify both object-client
        // peers; symmetric intents would create two independent connection
        // attempts before the NotRequired state is published.
        await using var leftMonitor = left.OpenMonitor();
        await using var rightMonitor = right.OpenMonitor();
        right.Start();
        left.Start();

        var leftObservedNotRequired = false;
        var rightObservedNotRequired = false;
        await WaitUntilAsync(() =>
        {
            leftObservedNotRequired |= Drain(leftMonitor)
                .Any(meshEvent =>
                    meshEvent.Kind == MeshMonitorEventKind.PeerNotRequired
                    && meshEvent.PeerRid == right.RoutingId
                );
            rightObservedNotRequired |= Drain(rightMonitor)
                .Any(meshEvent =>
                    meshEvent.Kind == MeshMonitorEventKind.PeerNotRequired
                    && meshEvent.PeerRid == left.RoutingId
                );
            return leftObservedNotRequired && rightObservedNotRequired;
        });

        Assert.Equal(0u, left.Status().AdmittedPeerCount);
        Assert.Equal(0u, right.Status().AdmittedPeerCount);
        Assert.Equal(0UL, leftMonitor.Status().PeerRejected);
        Assert.Equal(0UL, rightMonitor.Status().PeerRejected);
        Assert.True(leftObservedNotRequired);
        Assert.True(rightObservedNotRequired);
    }

    [Fact]
    public async Task Manual_Object_Client_Pair_With_Zero_Weight_Server_Channel_Is_Admitted()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var left = new ZLinkManagedMeshNode(context, "orders");
        await using var right = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var leftEndpoint = $"inproc://orders-channel-left-{suffix}";
        var rightEndpoint = $"inproc://orders-channel-right-{suffix}";

        left.SetRoutingId(RoutingId.From("orders-channel-left"));
        left.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        left.AddChannel("orders");
        left.SetChannelWeight("orders", 0);
        left.SetBind(leftEndpoint);
        left.ConnectPeer(rightEndpoint, RoutingId.From("orders-channel-right"));
        right.SetRoutingId(RoutingId.From("orders-channel-right"));
        right.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        right.SetBind(rightEndpoint);
        right.Start();
        left.Start();

        await WaitUntilAsync(() =>
            left.Peers().Any(static peer => peer.State == MeshPeerState.Admitted)
            && right.Peers().Any(static peer => peer.State == MeshPeerState.Admitted)
        );

        Assert.Equal(1u, left.Status().AdmittedPeerCount);
        Assert.Equal(1u, right.Status().AdmittedPeerCount);
        Assert.DoesNotContain(
            left.Peers().Concat(right.Peers()),
            static peer => peer.State == MeshPeerState.NotRequired
        );
    }

    [Fact]
    public async Task Repeated_Client_Hello_Without_Reading_Admit_Keeps_One_NotRequired_Peer()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://orders-client-target-{suffix}";
        var sourceEndpoint = $"inproc://orders-client-source-{suffix}";
        var sourceRid = RoutingId.From("orders-client-source");

        target.SetRoutingId(RoutingId.From("orders-client-target"));
        target.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        target.SetBind(targetEndpoint);
        target.Start();

        using var source = context.CreateDealerSocket();
        source.SetRoutingId(sourceRid);
        source.Connect(targetEndpoint);
        var encodedHello = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            "orders",
            sourceEndpoint,
            lifecycleGeneration: 1,
            descriptorRevision: 1,
            new Dictionary<string, uint>(StringComparer.Ordinal),
            objectRole: (byte)ZLinkMeshNodeObjectRole.Client
        );
        using (var firstHello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encodedHello))
            await source.Send().Message(firstHello).Async(CancellationToken.None).Admitted;
        using (var repeatedHello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encodedHello))
            await source.Send().Message(repeatedHello).Async(CancellationToken.None).Admitted;

        await WaitUntilAsync(() =>
            target.Peers().Length == 1 && target.Peers()[0].State == MeshPeerState.NotRequired
        );
        await Task.Delay(TimeSpan.FromMilliseconds(1100));

        var peer = Assert.Single(target.Peers());
        Assert.Equal(sourceRid, peer.RoutingId);
        Assert.Equal(MeshPeerState.NotRequired, peer.State);
    }

    [Fact]
    public async Task Framework_Node_Relay_To_ObjectClient_Uses_The_Admitted_Connection()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var server = new ZLinkManagedMeshNode(context, "orders");
        await using var client = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var serverEndpoint = $"inproc://orders-server-{suffix}";
        var clientEndpoint = $"inproc://orders-client-{suffix}";
        var clientRid = RoutingId.From("orders-client");

        server.SetRoutingId(RoutingId.From("orders-server"));
        server.SetObjectRole(ZLinkMeshNodeObjectRole.Server);
        server.SetBind(serverEndpoint);
        server.ConnectPeer(clientEndpoint, clientRid);
        client.SetRoutingId(clientRid);
        client.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        client.SetBind(clientEndpoint);
        client.Start();
        server.Start();

        await WaitUntilAsync(() =>
            server.Peers().Any(static peer => peer.State == MeshPeerState.Admitted)
            && client.Peers().Any(static peer => peer.State == MeshPeerState.Admitted)
        );
        var peerCount = server.Peers().Length;
        using var payload = Message.From(new byte[] { 1 });

        Assert.Equal(SubmitResult.Ok, server.SendToNode(clientRid, [payload]));
        Assert.Equal(peerCount, server.Peers().Length);

        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            ready.Reset();
            client.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count > 0;
        });
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Contains(
            MeshRecordKind.NodeSend,
            Enumerable.Range(0, received.Count).Select(index => received[index].Kind)
        );
    }

    [Fact]
    public async Task Managed_mesh_pump_defers_application_dispatch_while_shared_capacity_is_saturated()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ServiceRuntimeFoundationTests),
                nameof(
                    Managed_mesh_pump_defers_application_dispatch_while_shared_capacity_is_saturated
                )
            )
        )
            return;

        var completionBound = TimeSpan.FromSeconds(5);
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        // The process owns this poller until both logical node sources leave it.
        using var receivePoller = new PausedReceivePoller(
            RoutingId.From("orders-pre-receive-target")
        );
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue,
            receivePollerFactory: () => receivePoller
        );
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            applicationJobQueue
        );
        var dispatched = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var receivedRecords = 0;
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                Interlocked.Add(ref receivedRecords, records.Count);
                foreach (var record in records)
                    record.Dispose();
                dispatched.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://orders-pre-receive-source-{suffix}";
        var targetEndpoint = $"inproc://orders-pre-receive-target-{suffix}";
        var sourceRid = RoutingId.From("orders-pre-receive-source");
        var targetRid = RoutingId.From("orders-pre-receive-target");

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        try
        {
            target.Start();
            pump.EnsureStarted();
            source.Start();

            await WaitUntilAsync(() =>
                source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
            );

            // Preserve actual readiness while holding the owner before its next permit reserve.
            receivePoller.PauseNextReceive();
            using var payload = Message.From(new byte[] { 1, 2, 3 });
            Assert.Equal(SubmitResult.Ok, source.SendToNode(targetRid, [payload]));
            await receivePoller.ReceivePaused.Task.WaitAsync(completionBound);

            using var occupied = await applicationJobQueue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            );
            Assert.Equal(
                ZLinkApplicationJobQueuePressureState.Paused,
                applicationJobQueue.GetStatus().PressureState
            );

            Assert.False(dispatched.Task.IsCompleted);
            Assert.Equal(0UL, applicationJobQueue.GetStatus().CapacityWaiters);
            Assert.Equal(0UL, target.Status().PendingApplicationMessages);
            Assert.Equal(0, Volatile.Read(ref receivedRecords));

            receivePoller.ResumeReceive();
            await WaitUntilAsync(() => applicationJobQueue.GetStatus().CapacityWaiters == 1);
            var saturated = applicationJobQueue.GetStatus();
            Assert.Equal(1UL, saturated.CapacityWaiters);
            Assert.Equal(1UL, saturated.PermitsInUse);
            Assert.Equal(0UL, target.Status().PendingApplicationMessages);
            Assert.False(dispatched.Task.IsCompleted);
            Assert.Equal(0, Volatile.Read(ref receivedRecords));

            occupied.Dispose();
            await dispatched.Task.WaitAsync(completionBound);
            var drained = applicationJobQueue.GetStatus();
            await WaitUntilAsync(() =>
            {
                drained = applicationJobQueue.GetStatus();
                return target.Status().PendingApplicationMessages == 0
                    && drained.PressureState == ZLinkApplicationJobQueuePressureState.Running
                    && drained.CapacityWaiters == 0
                    && drained.PermitsInUse == 0;
            });
            await pump.DisposeAsync();
            Assert.Equal(1, Volatile.Read(ref receivedRecords));
            Assert.Equal(ZLinkApplicationJobQueuePressureState.Running, drained.PressureState);
            Assert.Equal(0UL, drained.CapacityWaiters);
            Assert.Equal(0UL, drained.ReservedSupplyPermits);
            Assert.Equal(0UL, drained.QueuedApplicationJobs);
            Assert.Equal(0UL, drained.PermitsInUse);
            Assert.Equal(0UL, target.Status().PendingApplicationMessages);
            Assert.Equal(0UL, applicationJobQueue.GetPressureMetrics().FlowStateConfigFailures);
        }
        finally
        {
            receivePoller.ResumeReceive();
        }
    }

    [Fact]
    public async Task Managed_mesh_pump_claims_preadmitted_records_within_shared_capacity()
    {
        const int capacity = 8;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: capacity,
                EffectiveProcessorCount: capacity,
                EffectiveMaxQueuedApplicationJobs: capacity
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(capacity)
        );
        var pausePermitCount = applicationJobQueue.GetStatus().PausePermitCount;
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue
        );
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            applicationJobQueue
        );
        var completed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var receivedCount = 0;
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                Assert.Single(records).Dispose();
                if (Interlocked.Increment(ref receivedCount) == capacity)
                    completed.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://orders-batch-source-{suffix}";
        var targetEndpoint = $"inproc://orders-batch-target-{suffix}";
        var sourceRid = RoutingId.From("orders-batch-source");
        var targetRid = RoutingId.From("orders-batch-target");

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        var pausedFlow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resumedFlow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var flowRegistration = applicationJobQueue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                if (state == ReceiveFlowState.Paused)
                    pausedFlow.TrySetResult();
                else if (pausedFlow.Task.IsCompleted)
                    resumedFlow.TrySetResult();
            }
        );

        // Spec 04 §1: permits reserved for a receive are not waiting jobs, so
        // only the queued ones pause the flow.
        using (
            var reservation = await applicationJobQueue.AcquireBatchAsync(
                capacity,
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            )
        )
        {
            Assert.Equal(capacity, reservation.Count);
            // The metric counts only what a source without PAUSED reserved.
            Assert.Equal(0UL, applicationJobQueue.GetStatus().ReservedSupplyPermits);
            Assert.False(pausedFlow.Task.IsCompleted);
        }
        var occupied = new List<ZLinkApplicationJobQueueLease>();
        for (var index = 0; index < capacity; index++)
            occupied.Add(
                await applicationJobQueue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.Remote
                )
            );
        await pausedFlow.Task.WaitAsync(TimeSpan.FromSeconds(5));
        foreach (var lease in occupied)
            lease.Dispose();
        Assert.Equal(0UL, target.Status().PendingApplicationMessages);
        var batchReady = WaitUntilAsync(() =>
            target.Status().PendingApplicationMessages >= pausePermitCount
        );
        await resumedFlow.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var resumed = applicationJobQueue.GetStatus();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Running, resumed.PressureState);
        Assert.Equal(0UL, resumed.PermitsInUse);

        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        for (var index = 0; index < capacity; index++)
        {
            using var payload = Message.From(new byte[] { checked((byte)index) });
            Assert.Equal(SubmitResult.Ok, source.SendToNode(targetRid, [payload]));
        }
        await batchReady;
        // Spec 04 §3: the preadmitted records retain their queued permits
        // until the pump starts their handlers; §6 pauses the flow at the pause
        // count and keeps it paused above the resume count.
        var paused = applicationJobQueue.GetStatus();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, paused.PressureState);
        Assert.InRange(paused.PermitsInUse, paused.ResumePermitCount + 1, (ulong)capacity);
        pump.EnsureStarted();

        await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(capacity, Volatile.Read(ref receivedCount));
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
        Assert.InRange(
            applicationJobQueue.GetStatus().PeakPermitsInUse,
            paused.PausePermitCount,
            (ulong)capacity
        );
    }

    // Spec 04 §10: jobs that pile up behind one owner do not keep an arrived record of
    // another owner in Core, although the host tells its peers to pause.
    [Fact]
    public async Task Managed_mesh_receives_for_another_owner_past_the_job_count()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ServiceRuntimeFoundationTests),
                nameof(Managed_mesh_receives_for_another_owner_past_the_job_count)
            )
        )
            return;
        const int capacity = 2;
        const int piled = 6;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity)
        );
        using var receivePoller = new PausedReceivePoller(RoutingId.From("orders-piled-target"));
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue,
            receivePollerFactory: () => receivePoller
        );
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            applicationJobQueue
        );
        var waiting =
            new System.Collections.Concurrent.ConcurrentQueue<ZLinkBackendRouteReceived>();
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var record in records)
                    waiting.Enqueue(record);
                return ValueTask.CompletedTask;
            }
        );
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://orders-piled-target-{suffix}";
        var targetRid = RoutingId.From("orders-piled-target");
        source.SetRoutingId(RoutingId.From("orders-piled-source"));
        source.SetBind($"inproc://orders-piled-source-{suffix}");
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel("events");
        var spot = (ZLinkManagedSpot)target.GetOrCreateSpot($"other-{suffix}", out _);
        spot.SetSubscription("events", "created");
        var state = pump.RegisterSpot(spot.SpotId);
        var subscriptionObserved = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var other = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pump.SetDispatchHandler(
            spot.SpotId,
            _ =>
            {
                if (state.Subscriptions.TryDequeue(out var message))
                {
                    var marker = message.Parts[0].AsSpan()[0];
                    message.ApplicationJobAdmission?.Dispose();
                    message.Dispose();
                    if (marker == 8)
                        subscriptionObserved.TrySetResult();
                    else if (marker == 9)
                        other.TrySetResult();
                }
                return (ValueTask.CompletedTask, null);
            }
        );
        try
        {
            target.Start();
            pump.EnsureStarted();
            source.Start();
            await WaitUntilAsync(() =>
                source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
            );

            // Peer admission does not prove that the channel subscription has
            // reached the publisher. Retry warmup events until this owner sees
            // one, so propagation delay cannot lose the only readiness signal.
            using var warmupDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!subscriptionObserved.Task.IsCompleted)
            {
                using var payload = Message.From(new byte[] { 8 });
                source.EntrySpot().Publish("events", "created", [payload]);
                try
                {
                    await subscriptionObserved.Task.WaitAsync(
                        TimeSpan.FromMilliseconds(50),
                        warmupDeadline.Token
                    );
                }
                catch (TimeoutException) { }
            }
            await subscriptionObserved.Task.WaitAsync(warmupDeadline.Token);

            // Everything arrives before the target reads the first record.
            receivePoller.PauseNextReceive();
            for (var index = 0; index < piled; index++)
            {
                using var payload = Message.From(new byte[] { checked((byte)index) });
                Assert.Equal(SubmitResult.Ok, source.SendToNode(targetRid, [payload]));
            }
            await receivePoller.ReceivePaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                using var payload = Message.From(new byte[] { 9 });
                source.EntrySpot().Publish("events", "created", [payload]);
                // Publish only schedules the send. Finish the inproc submissions before
                // the six node routes can pause the sender.
                var submissions = await source._inboundOperationLane.RunAsync(() =>
                    source._inboundOperations.ToArray()
                );
                await Task.WhenAll(submissions).WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                receivePoller.ResumeReceive();
            }

            await other.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => waiting.Count == piled);
            var status = applicationJobQueue.GetStatus();
            Assert.Equal((ulong)piled, status.QueuedApplicationJobs);
            Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, status.PressureState);
        }
        finally
        {
            receivePoller.ResumeReceive();
            foreach (var record in waiting)
                record.Dispose();
        }
        Assert.Equal(0UL, applicationJobQueue.JobMemoryBytes);
    }

    // The peer's 15 s stand still while this node cannot read, but the end of its
    // connection is an event, not silence (transport liveness §3).
    [Fact]
    public async Task Managed_mesh_drops_a_disconnected_peer_while_it_waits_for_job_memory()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        // Only the memory is full. A full count would pause the peer, which then sends nothing.
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 100, 1, 100),
            jobMemoryLimitBytes: 1
        );
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue
        );
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://orders-full-target-{suffix}";
        var targetRid = RoutingId.From("orders-full-target");
        source.SetRoutingId(RoutingId.From("orders-full-source"));
        source.SetBind($"inproc://orders-full-source-{suffix}");
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        using var full = applicationJobQueue.CountHeld(ZLinkApplicationJobOrigin.Local, 0);
        // A permit that the node took before the memory filled still admits a record, so
        // one more is sent until the node has to wait.
        await WaitUntilAsync(() =>
        {
            if (applicationJobQueue.GetStatus().CapacityWaiters == 1)
                return true;
            using var payload = Message.From(new byte[] { 1 });
            Assert.Equal(SubmitResult.Ok, source.SendToNode(targetRid, [payload]));
            return false;
        });
        Assert.Equal(1U, target.Status().AdmittedPeerCount);

        await source.DisposeAsync();
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 0);
        Assert.Equal(1UL, applicationJobQueue.GetStatus().CapacityWaiters);
    }

    // Spec 01 §9: a request that ends while its paused target gives it no room is taken
    // back, and the room that appears later goes to the requests that still have a caller.
    [Fact]
    public async Task Managed_mesh_request_that_ended_before_it_was_sent_never_arrives()
    {
        const int each = 10;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        await using var requester = new ZLinkManagedMeshNode(context, "orders");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue
        );
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://orders-withdraw-target-{suffix}";
        var targetRid = RoutingId.From("orders-withdraw-target");
        requester.SetRoutingId(RoutingId.From("orders-withdraw-requester"));
        requester.SetBind($"inproc://orders-withdraw-requester-{suffix}");
        requester.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.Start();
        requester.Start();
        await WaitUntilAsync(() =>
            requester.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var arrived = new List<byte>();
        var paused = applicationJobQueue.CountHeld(ZLinkApplicationJobOrigin.Local, 0);
        // The requester's Core hears of the pause on its own time. Until then a request
        // still arrives, and it ends unanswered.
        do
        {
            arrived.Clear();
            Request(0, TimeSpan.FromMilliseconds(100));
            await WaitForTimeoutsAsync(1);
            ReceiveArrived();
        } while (arrived.Count != 0);
        // Every live request waits between one that expires and one that its caller cancels.
        const byte expired = 1;
        const byte cancelled = 2;
        const byte last = 3;
        const byte firstLive = 10;
        using var cancel = new CancellationTokenSource();
        var cancelledCalls = new List<Task>();
        for (var index = 0; index < each; index++)
        {
            Request(expired, TimeSpan.FromMilliseconds(200));
            Request(checked((byte)(firstLive + index)), TimeSpan.FromSeconds(30));
            using var part = Message.From(new[] { cancelled });
            cancelledCalls.Add(
                requester
                    .RequestToNodeDirectAsync(
                        targetRid,
                        [part],
                        SendFlags.None,
                        null,
                        TimeSpan.FromSeconds(30),
                        cancel.Token
                    )
                    .AsTask()
            );
        }
        await WaitForTimeoutsAsync(each);
        cancel.Cancel();
        foreach (var call in cancelledCalls)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                call.WaitAsync(TimeSpan.FromSeconds(5))
            );
        Assert.Equal(0, ReceiveArrived());
        paused.Dispose();

        await WaitUntilAsync(() => ReceiveArrived() >= each);
        // One more record lets any ended request before it arrive.
        Request(last, TimeSpan.FromSeconds(30));
        await WaitUntilAsync(() => arrived.Contains(last) || ReceiveArrived() > each + 1);
        Assert.Equal(
            Enumerable.Range(firstLive, each).Select(static value => (byte)value).Prepend(last),
            arrived.Order()
        );

        async Task WaitForTimeoutsAsync(int count)
        {
            var results = new List<int>();
            await WaitUntilAsync(() =>
            {
                Drain(
                    requester,
                    MeshReadyDomains.Infrastructure,
                    record => results.Add(record.TerminalResult)
                );
                return results.Count == count;
            });
            Assert.All(results, static result => Assert.Equal((int)RequestResult.TimedOut, result));
        }

        void Request(byte value, TimeSpan timeout)
        {
            using var part = Message.From(new[] { value });
            Assert.Equal(
                SubmitResult.Ok,
                requester.RequestToNode(targetRid, [part], out _, timeout)
            );
        }

        int ReceiveArrived()
        {
            Drain(
                target,
                MeshReadyDomains.Application,
                record => arrived.Add(record.ApplicationPayloadView!.Value.GetSpan(0)[0])
            );
            return arrived.Count;
        }

        static void Drain(
            ZLinkManagedMeshNode node,
            MeshReadyDomains domains,
            Action<MeshReceiveRecord> take
        )
        {
            using var ready = new MeshReadyBatch();
            node.DrainReady(domains, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                if (!claim.Receive(received, RecvFlags.DontWait))
                    continue;
                for (var record = 0; record < received.Count; record++)
                    take(received[record]);
            }
        }
    }

    // Spec 04 §3: one publish waits for one permit, however many Spots on this host get it.
    [Fact]
    public async Task Managed_mesh_local_publish_waits_once_for_all_its_jobs()
    {
        const int children = 3;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: 1
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "events",
            applicationJobQueue: applicationJobQueue
        );
        node.SetRoutingId(RoutingId.From("events-local"));
        node.SetBind($"inproc://events-local-{Guid.NewGuid():N}");
        node.AddChannel("events");
        for (var index = 0; index < children; index++)
            (
                (ZLinkManagedSpot)node.GetOrCreateSpot($"events-local-{index}", out _)
            ).SetSubscription("events", "created");
        using var ready = new SemaphoreSlim(0);
        node.SetReadyHandler(domains =>
        {
            ready.Release();
            return domains;
        });
        node.Start();
        var full = applicationJobQueue.CountHeld(ZLinkApplicationJobOrigin.Remote, 0);
        using var header = Message.From(new byte[100]);
        using var payload = Message.From(new byte[1000]);
        node.EntrySpot().Publish("events", "created", [header, payload]);

        Assert.Equal(1UL, applicationJobQueue.GetStatus().CapacityWaiters);
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
        full.Dispose();
        var jobs = await ClaimMulticastChildrenAsync(node, ready, children);
        try
        {
            Assert.Equal((ulong)children, applicationJobQueue.GetStatus().QueuedApplicationJobs);
            // Header and payload count for each of them.
            Assert.Equal(children * (4096UL + 2 * 1100), applicationJobQueue.JobMemoryBytes);
        }
        finally
        {
            jobs.ForEach(static job => job.Dispose());
        }
        Assert.Equal(0UL, applicationJobQueue.JobMemoryBytes);
    }

    [Fact]
    public async Task Managed_mesh_terminal_completion_progresses_while_ordinary_job_flow_is_saturated()
    {
        //  Spec 33-core-hwm-application-job-flow §8: terminal reply/error
        //  completion progresses independently of ordinary job-flow
        //  saturation. The requester's Application Job Queue is saturated
        //  (limit 1 held externally),
        //  yet a request reply terminal still completes through the native
        //  completion path onto the Infrastructure domain.
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var requesterPeers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var replierPeers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        await using var requester = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue,
            peersByRid: requesterPeers
        );
        await using var replier = new ZLinkManagedMeshNode(
            context,
            "orders",
            peersByRid: replierPeers
        );
        var suffix = Guid.NewGuid().ToString("N");
        var requesterEndpoint = $"inproc://orders-saturated-requester-{suffix}";
        var replierEndpoint = $"inproc://orders-saturated-replier-{suffix}";
        var requesterRid = RoutingId.From("orders-saturated-requester");
        var replierRid = RoutingId.From("orders-saturated-replier");

        requester.SetRoutingId(requesterRid);
        requester.SetBind(requesterEndpoint);
        requester.ConnectPeer(replierEndpoint, replierRid);
        replier.SetRoutingId(replierRid);
        replier.SetBind(replierEndpoint);
        replier.Start();
        requester.Start();

        await WaitUntilAsync(() =>
            requester.Status().AdmittedPeerCount == 1 && replier.Status().AdmittedPeerCount == 1
        );

        //  Transport liveness §3: each peer probes right after admission and
        //  the probe and ACK are ordinary data-line records. Saturate only
        //  after both admission-time exchanges are consumed.
        static bool LivenessSettled(
            Dictionary<RoutingId, ZLinkMeshPeer> nodePeers,
            RoutingId peerRid
        )
        {
            var liveness = nodePeers[peerRid].Liveness;
            return liveness is not null
                && liveness.OutstandingProbeId == 0
                && liveness.TimeUntilNextActivity(Stopwatch.GetTimestamp()) > TimeSpan.Zero;
        }
        await WaitUntilAsync(() =>
            LivenessSettled(requesterPeers, replierRid)
            && LivenessSettled(replierPeers, requesterRid)
        );

        //  Saturate the requester's ordinary job flow: the single permit is
        //  held externally, so Core pauses the inbound application lane.
        using var occupied = await applicationJobQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(0UL, applicationJobQueue.GetStatus().CapacityWaiters);
        Assert.Equal(0UL, requester.Status().PendingApplicationMessages);

        var admittedLiveness = requesterPeers[replierRid].Liveness!;
        var submittedAt = Stopwatch.GetTimestamp();

        //  The saturated requester issues a request; the replier answers.
        using var requestPart = Message.From(new byte[] { 4, 5, 6 });
        Assert.Equal(
            SubmitResult.Ok,
            requester.RequestToNode(
                replierRid,
                [requestPart],
                out var operationId,
                TimeSpan.FromSeconds(3)
            )
        );

        using var replierReady = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            replierReady.Reset();
            replier.DrainReady(MeshReadyDomains.Application, replierReady, RecvFlags.DontWait);
            return replierReady.Count == 1;
        });
        using var replierClaim = replierReady.TakeClaim(0);
        using var replierBatch = new MeshReceiveBatch();
        Assert.True(replierClaim.Receive(replierBatch, RecvFlags.DontWait));
        Assert.Equal(1, replierBatch.Count);
        var request = replierBatch[0];
        Assert.Equal(MeshRecordKind.NodeRequest, request.Kind);
        using var replyPart = Message.From(new byte[] { 9, 8, 7 });
        Assert.Equal(SubmitResult.Ok, request.Reply([replyPart]));

        //  The reply terminal completes while the ordinary lane stays
        //  saturated: the completion is drained from the Infrastructure
        //  domain without ever passing the application admission gate.
        using var completionReady = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            completionReady.Reset();
            requester.DrainReady(
                MeshReadyDomains.Infrastructure,
                completionReady,
                RecvFlags.DontWait
            );
            return completionReady.Count == 1;
        });
        var saturated = applicationJobQueue.GetStatus();
        Assert.Equal(1UL, saturated.PermitsInUse);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, saturated.PressureState);
        Assert.Equal(0UL, requester.Status().PendingApplicationMessages);
        using var completionClaim = completionReady.TakeClaim(0);
        using var completionBatch = new MeshReceiveBatch();
        Assert.True(completionClaim.Receive(completionBatch, RecvFlags.DontWait));
        Assert.Equal(1, completionBatch.Count);
        var completion = completionBatch[0];
        Assert.Equal(MeshRecordKind.Completion, completion.Kind);
        Assert.Equal(operationId, completion.OperationId);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.True(admittedLiveness.DeadlineTimestamp >= submittedAt + 15 * Stopwatch.Frequency);

        //  Closing removes the receive-flow target and its pre-receive waiter,
        //  if one is outstanding, before the external permit is returned.
        await requester.DisposeAsync();
        occupied.Dispose();
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            applicationJobQueue.GetStatus().PressureState
        );
    }

    [Fact]
    public async Task Raw_dealer_admission_resumes_after_a_backpressured_peer_reads()
    {
        const ulong BackpressureHighWaterMark = 1;
        const int MaximumFillerRecords = 32;
        const int AdmissionWaitTimeoutSeconds = 5;

        await using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var peer = context.CreateRouterSocket();
        using var source = context.CreateDealerSocket();
        var suffix = Guid.NewGuid().ToString("N");
        var endpoint = $"inproc://raw-dealer-backpressure-{suffix}";
        var peerRid = RoutingId.From("raw-dealer-backpressure-peer");
        var sourceRid = RoutingId.From("raw-dealer-backpressure-source");

        peer.Options.ReceiveHighWaterMark = BackpressureHighWaterMark;
        source.Options.SendHighWaterMark = BackpressureHighWaterMark;
        peer.SetRoutingId(peerRid);
        source.SetRoutingId(sourceRid);
        peer.Bind(endpoint);
        source.Connect(endpoint);

        using (var handshake = Message.From("ready"))
            source.Send().Message(handshake).Submit();
        using (var received = Received.Create())
            Assert.True(peer.Recv(received));

        using var sourceCompletionOwner = new TestCompletionPollerDriver(source);
        var acceptedCount = 0;
        SendSubmission blocked = default;
        for (var sequence = 0; sequence < MaximumFillerRecords; sequence++)
        {
            using var payload = Message.From(BitConverter.GetBytes(sequence));
            var submission = source.Send().Message(payload).Async();
            if (submission.Result == SubmitResult.Backpressured)
            {
                blocked = submission;
                break;
            }
            Assert.Equal(SubmitResult.Ok, submission.Result);
            acceptedCount++;
        }

        Assert.True(acceptedCount > 0);
        Assert.Equal(SubmitResult.Backpressured, blocked.Result);
        for (var index = 0; index < acceptedCount; index++)
        {
            using var received = Received.Create();
            Assert.True(peer.Recv(received));
        }

        await blocked
            .EnsureAcceptedAsync()
            .WaitAsync(TimeSpan.FromSeconds(AdmissionWaitTimeoutSeconds));
        using var admitted = Received.Create();
        Assert.True(peer.Recv(admitted));
    }

    [Fact]
    public async Task Managed_mesh_node_releases_shared_permit_after_control_and_malformed_records()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var target = new ZLinkManagedMeshNode(
            context,
            "orders",
            applicationJobQueue: applicationJobQueue
        );
        await using var monitor = target.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://orders-finite-control-target-{suffix}";
        var sourceEndpoint = $"inproc://orders-finite-control-source-{suffix}";
        var sourceRid = RoutingId.From("orders-finite-control-source");

        target.SetRoutingId(RoutingId.From("orders-finite-control-target"));
        target.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        target.SetBind(targetEndpoint);
        target.Start();

        using var source = context.CreateDealerSocket();
        source.SetRoutingId(sourceRid);
        source.Connect(targetEndpoint);
        using var sourceCompletionOwner = new TestCompletionPollerDriver(source);
        using (
            var hello = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    "orders",
                    sourceEndpoint,
                    lifecycleGeneration: 1,
                    descriptorRevision: 1,
                    new Dictionary<string, uint>(StringComparer.Ordinal),
                    objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                )
            )
        )
            await source.Send().Message(hello).Async(CancellationToken.None).Admitted;

        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            source,
            "orders",
            sourceEndpoint
        );
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
        var controlStatus = applicationJobQueue.GetStatus();
        // RouteMesh does not count what it reserves, and a control record is no job.
        Assert.Equal(0UL, controlStatus.PeakPermitsInUse);
        Assert.Equal(0U, target.Status().PendingApplicationMessages);
        Assert.Equal(0UL, controlStatus.ReservedSupplyPermits);
        Assert.Equal(0UL, controlStatus.QueuedApplicationJobs);

        applicationJobQueue.ResetMetrics();
        var protocolErrors = monitor.Status().ProtocolErrors;
        using (var malformed = Message.From(new byte[] { 1, 2, 3, 4, 5 }))
            await source.Send().Message(malformed).Async(CancellationToken.None).Admitted;

        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
        var malformedStatus = applicationJobQueue.GetStatus();
        Assert.Equal(0UL, malformedStatus.PeakPermitsInUse);
        Assert.Equal(0U, target.Status().PendingApplicationMessages);
        Assert.Equal(0UL, malformedStatus.ReservedSupplyPermits);
        Assert.Equal(0UL, malformedStatus.QueuedApplicationJobs);
    }

    [Fact]
    public async Task Managed_mesh_logical_multicast_delivers_every_child_past_the_limits_with_one_permit_each()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var source = new ZLinkManagedMeshNode(context, "events");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "events",
            applicationJobQueue: applicationJobQueue
        );
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            applicationJobQueue
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://events-multicast-source-{suffix}";
        var targetEndpoint = $"inproc://events-multicast-target-{suffix}";
        var sourceRid = RoutingId.From("events-multicast-source");
        var targetRid = RoutingId.From("events-multicast-target");
        const string channelName = "events";
        const string topic = "created";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel(channelName);
        var firstSpot = (ZLinkManagedSpot)target.GetOrCreateSpot($"events-first-{suffix}", out _);
        var secondSpot = (ZLinkManagedSpot)target.GetOrCreateSpot($"events-second-{suffix}", out _);
        firstSpot.SetSubscription(channelName, topic);
        secondSpot.SetSubscription(channelName, topic);

        var firstDelivery = new TaskCompletionSource<ZLinkBackendSubscribeMessage>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondDelivery = new TaskCompletionSource<ZLinkBackendSubscribeMessage>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var deliveries = 0;
        void Capture(ZLinkMeshDispatchPump.SpotDispatchState state)
        {
            if (!state.Subscriptions.TryDequeue(out var message))
                return;
            if (Interlocked.Increment(ref deliveries) == 1)
                firstDelivery.TrySetResult(message);
            else
                secondDelivery.TrySetResult(message);
        }

        var firstState = pump.RegisterSpot(firstSpot.SpotId);
        var secondState = pump.RegisterSpot(secondSpot.SpotId);
        pump.SetDispatchHandler(
            firstSpot.SpotId,
            _ =>
            {
                Capture(firstState);
                return (ValueTask.CompletedTask, null);
            }
        );
        pump.SetDispatchHandler(
            secondSpot.SpotId,
            _ =>
            {
                Capture(secondState);
                return (ValueTask.CompletedTask, null);
            }
        );

        target.Start();
        pump.EnsureStarted();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var sourceSpot = source.EntrySpot();
        using var payload = Message.From(new byte[] { 7, 8, 9 });
        sourceSpot.Publish(channelName, topic, [payload]);

        using var first = await firstDelivery.Task.WaitAsync(TimeSpan.FromSeconds(3));
        // The record is in memory already, so its second child waits for nothing (spec 04 §3).
        using var second = await secondDelivery.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.Equal(2UL, applicationJobQueue.GetStatus().QueuedApplicationJobs);
        Assert.NotNull(first.ApplicationJobAdmission);
        Assert.NotNull(second.ApplicationJobAdmission);
        Assert.NotSame(first.ApplicationJobAdmission, second.ApplicationJobAdmission);
        first.ApplicationJobAdmission!.Dispose();
        Assert.Equal(1UL, applicationJobQueue.GetStatus().QueuedApplicationJobs);
        second.ApplicationJobAdmission!.Dispose();

        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
        Assert.Equal(2, Volatile.Read(ref deliveries));
    }

    [Fact]
    public async Task Managed_mesh_logical_multicast_posts_each_child_with_its_own_receive_permit()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var source = new ZLinkManagedMeshNode(context, "events");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "events",
            applicationJobQueue: applicationJobQueue
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://events-fanout-source-{suffix}";
        var targetEndpoint = $"inproc://events-fanout-target-{suffix}";
        var targetRid = RoutingId.From("events-fanout-target");
        const string channelName = "events";
        const string topic = "created";
        const int children = 3;

        source.SetRoutingId(RoutingId.From("events-fanout-source"));
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel(channelName);
        for (var index = 0; index < children; index++)
            (
                (ZLinkManagedSpot)target.GetOrCreateSpot($"events-fanout-{index}-{suffix}", out _)
            ).SetSubscription(channelName, topic);

        // The test is the mailbox consumer, so each claim shows exactly which
        // children the receive source has posted and with which permits.
        using var ready = new SemaphoreSlim(0);
        target.SetReadyHandler(domains =>
        {
            ready.Release();
            return domains;
        });
        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        using var payload = Message.From(new byte[] { 7, 8, 9 });
        source.EntrySpot().Publish(channelName, topic, [payload]);

        // Spec 04 application job queue: the receive permit moves into the owner
        // mailbox with the first child, and each other child counts its own.
        var admitted = await ClaimMulticastChildrenAsync(target, ready, children);
        try
        {
            Assert.Equal((ulong)children, applicationJobQueue.GetStatus().QueuedApplicationJobs);
            for (var child = 0; child < children; child++)
            {
                // The children wait for nothing. Only the source may wait, once, to receive.
                Assert.InRange(applicationJobQueue.GetStatus().CapacityWaiters, 0UL, 1UL);
                admitted[child].Dispose();
                Assert.Equal(
                    (ulong)(children - child - 1),
                    applicationJobQueue.GetStatus().QueuedApplicationJobs
                );
            }
        }
        finally
        {
            admitted.ForEach(static child => child.Dispose());
        }
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().CapacityWaiters == 0);
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
    }

    private static async Task<List<IDisposable>> ClaimMulticastChildrenAsync(
        ZLinkManagedMeshNode node,
        SemaphoreSlim ready,
        int count
    )
    {
        using var readyBatch = new MeshReadyBatch();
        using var receiveBatch = new MeshReceiveBatch();
        var children = new List<IDisposable>();
        try
        {
            while (children.Count < count)
            {
                Assert.True(
                    await ready.WaitAsync(TimeSpan.FromSeconds(3)),
                    "No multicast child reached an owner mailbox."
                );
                readyBatch.Reset();
                await node.DrainReadyAsync(
                    MeshReadyDomains.Application,
                    readyBatch,
                    RecvFlags.DontWait
                );
                for (var index = 0; index < readyBatch.Count; index++)
                {
                    receiveBatch.Reset();
                    await readyBatch
                        .TakeClaim(index)
                        .ReceiveAsync(receiveBatch, RecvFlags.DontWait);
                    for (var record = 0; record < receiveBatch.Count; record++)
                    {
                        if (receiveBatch[record].Kind != MeshRecordKind.SpotMulticast)
                            continue;
                        Assert.NotNull(receiveBatch.GetApplicationJobAdmission(record));
                        children.Add(receiveBatch.TakePayloadOwner(record)!);
                    }
                }
                receiveBatch.Reset();
            }
            return children;
        }
        catch
        {
            children.ForEach(static child => child.Dispose());
            throw;
        }
    }

    [Fact]
    public async Task Managed_mesh_shutdown_keeps_application_permit_until_the_admitted_multicast_child_finishes()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var applicationJobQueue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var source = new ZLinkManagedMeshNode(context, "events");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "events",
            applicationJobQueue: applicationJobQueue
        );
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            applicationJobQueue
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://events-shutdown-source-{suffix}";
        var targetEndpoint = $"inproc://events-shutdown-target-{suffix}";
        var sourceRid = RoutingId.From("events-shutdown-source");
        var targetRid = RoutingId.From("events-shutdown-target");
        const string channelName = "events";
        const string topic = "created";

        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.AddChannel(channelName);
        var firstSpot = (ZLinkManagedSpot)
            target.GetOrCreateSpot($"events-shutdown-first-{suffix}", out _);
        var secondSpot = (ZLinkManagedSpot)
            target.GetOrCreateSpot($"events-shutdown-second-{suffix}", out _);
        firstSpot.SetSubscription(channelName, topic);
        secondSpot.SetSubscription(channelName, topic);

        var delivered =
            new System.Collections.Concurrent.ConcurrentQueue<ZLinkBackendSubscribeMessage>();
        void Capture(ZLinkMeshDispatchPump.SpotDispatchState state)
        {
            if (state.Subscriptions.TryDequeue(out var message))
                delivered.Enqueue(message);
        }
        var firstState = pump.RegisterSpot(firstSpot.SpotId);
        var secondState = pump.RegisterSpot(secondSpot.SpotId);
        pump.SetDispatchHandler(
            firstSpot.SpotId,
            _ =>
            {
                Capture(firstState);
                return (ValueTask.CompletedTask, null);
            }
        );
        pump.SetDispatchHandler(
            secondSpot.SpotId,
            _ =>
            {
                Capture(secondState);
                return (ValueTask.CompletedTask, null);
            }
        );

        target.Start();
        pump.EnsureStarted();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var sourceSpot = source.EntrySpot();
        using var payload = Message.From(new byte[] { 7, 8, 9 });
        sourceSpot.Publish(channelName, topic, [payload]);

        await WaitUntilAsync(() => delivered.Count == 2);
        Assert.Equal(2UL, applicationJobQueue.GetStatus().PermitsInUse);

        await pump.DisposeAsync();
        await target.DisposeAsync();

        Assert.Equal(2UL, applicationJobQueue.GetStatus().PermitsInUse);
        foreach (var message in delivered)
        {
            message.ApplicationJobAdmission?.Dispose();
            message.Dispose();
        }
        await WaitUntilAsync(() => applicationJobQueue.GetStatus().PermitsInUse == 0);
    }

    [Fact]
    public async Task UnknownRidAdmissionsRemainBoundToTheirConfiguredEndpoints()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "orders");
        await using var targetA = new ZLinkManagedMeshNode(context, "orders");
        await using var targetB = new ZLinkManagedMeshNode(context, "orders");
        var suffix = Guid.NewGuid().ToString("N");
        var endpointA = $"inproc://orders-a-{suffix}";
        var endpointB = $"inproc://orders-b-{suffix}";

        source.SetRoutingId(RoutingId.From("orders-source"));
        source.SetBind($"inproc://orders-source-{suffix}");
        source.ConnectPeer(endpointA);
        source.ConnectPeer(endpointB);
        targetA.SetRoutingId(RoutingId.From("orders-a"));
        targetA.SetBind(endpointA);
        targetA.AddChannel("worker");
        targetB.SetRoutingId(RoutingId.From("orders-b"));
        targetB.SetBind(endpointB);
        targetB.AddChannel("worker");

        targetA.Start();
        targetB.Start();
        source.Start();

        await WaitUntilAsync(() => source.Status().AdmittedPeerCount == 2);
        var admittedEndpoints = source
            .Peers()
            .Where(static peer => peer.State == MeshPeerState.Admitted)
            .Select(static peer => peer.Endpoint)
            .Order(StringComparer.Ordinal)
            .ToArray();
        Assert.True(new[] { endpointA, endpointB }.SequenceEqual(admittedEndpoints));

        for (var index = 0; index < 4; index++)
        {
            using var payload = Message.From(new byte[] { checked((byte)index) });
            Assert.Equal(SubmitResult.Ok, source.EntrySpot().SendToChannel("worker", [payload]));
        }

        await WaitForApplicationRecordAsync(targetA);
        await WaitForApplicationRecordAsync(targetB);
    }

    [Fact]
    public async Task CompletionTable_CompletesTaskExactlyOnce()
    {
        var table = new ZLinkMeshCompletionTable();
        var operation = new MeshOperationId(0, 7);
        var calls = 0;
        Assert.True(table.Register(operation, (_, _) => Interlocked.Increment(ref calls)));

        var record = Completion(operation);
        table.Complete(record, Array.Empty<Message>());
        table.Complete(record, Array.Empty<Message>());
        await table.CompletionDrained;

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task CompletionTable_FailAllPreservesTerminalResult()
    {
        var table = new ZLinkMeshCompletionTable();
        var operation = new MeshOperationId(0, 8);
        RequestResult? completed = null;
        Assert.True(table.RegisterRequest(operation, (result, _) => completed = result));

        table.FailAll(RequestResult.Terminated);
        await table.CompletionDrained;

        Assert.Equal(RequestResult.Terminated, completed);
    }

    [Fact]
    public async Task CompletionTable_RegisterBeforeSubmitDispatchesOnSharedLane()
    {
        var table = new ZLinkMeshCompletionTable();
        var correlation = new MeshOperationId(7, 10);
        var completedDuringSubmit = false;

        var submit = table.RegisterRequestBeforeSubmit(
            correlation,
            (result, reply) =>
            {
                Assert.Equal(RequestResult.Ok, result);
                Assert.Empty(reply);
                Assert.True(ZLinkCompletionDispatcher.IsCurrentExecution);
                completedDuringSubmit = true;
            },
            id =>
            {
                Assert.Equal(correlation, id);
                table.Complete(Completion(id), Array.Empty<Message>());
                return SubmitResult.Ok;
            }
        );

        Assert.Equal(SubmitResult.Ok, submit);
        await table.CompletionDrained;
        Assert.True(completedDuringSubmit);
    }

    [Fact]
    public void CompletionTable_SubmitRejectionRemovesWaiter()
    {
        var table = new ZLinkMeshCompletionTable();
        var correlation = new MeshOperationId(7, 11);
        var calls = 0;
        Assert.Equal(
            SubmitResult.Backpressured,
            table.RegisterBeforeSubmit(
                correlation,
                (_, _) => calls++,
                _ => SubmitResult.Backpressured
            )
        );

        using var late = Message.From(new byte[] { 1 });
        table.Complete(Completion(correlation), [late]);

        Assert.Equal(0, calls);
        Assert.True(MessageTestAssertions.IsDisposed(late));
    }

    [Fact]
    public async Task InstanceAuthority_UsesExactStoreVersionAcrossReadyAndRelease()
    {
        var store = new ZLinkInMemoryLocationStore();
        var ownerRid = RoutingId.From("owner");
        var owner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("owner", TimeSpan.FromMinutes(1))
            )
            .Token;
        var descriptor = new ZLinkMeshNodeDescriptor(
            "mesh",
            ownerRid,
            3,
            1,
            "inproc://owner",
            new Dictionary<string, int> { ["mesh"] = 100 },
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            DateTimeOffset.UtcNow
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-owner",
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    "cart",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.InstanceSpot, "cart", 0, 0, 0)]
            ),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );

        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot");
        var creating = new ZLinkInstanceSpotAuthorityPayload(
            ZLinkInstanceSpotAuthorityState.Creating,
            "spot",
            "cart",
            "mesh",
            ownerRid,
            3,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration)
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    key,
                    "cart",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", ownerRid),
                    3,
                    owner,
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            "cart",
                            1
                        )
                    )
                )
            )
        );
        var readyPayload = creating with { State = ZLinkInstanceSpotAuthorityState.Ready };
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(
                reserved.Reservation,
                ZLinkInstanceSpotAuthorityPayloadCodec.Encode(readyPayload)
            )
        );
        Assert.Equal(reserved.Reservation.ObjectGeneration, committed.Snapshot.ObjectGeneration);
        Assert.Equal(
            reserved.Reservation.AuthorityOwnerGeneration,
            committed.Snapshot.AuthorityOwnerGeneration
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                key,
                reserved.Reservation.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
    }

    [Fact]
    public async Task MonitorClose_RejectsLateResourcePublication()
    {
        var monitor = new RawMeshMonitor();
        await monitor.DisposeAsync();
        monitor.Publish(MeshMonitorEventKind.StateChanged, MeshNodeState.Stopped);
        Assert.Null(monitor.Recv(RecvFlags.DontWait));
        Assert.Equal(MeshNodeState.Stopped, monitor.Status().State);
    }

    private static IReadOnlyList<MeshMonitorEvent> Drain(IMeshNodeMonitor monitor)
    {
        var events = new List<MeshMonitorEvent>();
        while (monitor.Recv(RecvFlags.DontWait) is { } meshEvent)
            events.Add(meshEvent);
        return events;
    }

    private static MeshReceiveRecord Completion(MeshOperationId operation) =>
        new(
            MeshRecordKind.Completion,
            MeshReadyDomains.Infrastructure,
            default,
            string.Empty,
            0,
            default,
            operation,
            MeshOperationKind.NodeRequest,
            null,
            null,
            null,
            0,
            0,
            0,
            0,
            null
        );

    private static ZLinkServiceWireCodec.AdmissionRecord DecodeAdmission(byte[] bytes)
    {
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                bytes,
                out _,
                out var admission,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        return admission;
    }

    private static int FindSequence(byte[] bytes, ReadOnlySpan<byte> sequence)
    {
        for (var offset = 0; offset <= bytes.Length - sequence.Length; offset++)
            if (bytes.AsSpan(offset, sequence.Length).SequenceEqual(sequence))
                return offset;
        throw new InvalidOperationException("Test sequence was not found.");
    }

    private static async Task WaitForApplicationRecordAsync(ZLinkManagedMeshNode node)
    {
        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            ready.Reset();
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count > 0;
        });
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Contains(
            MeshRecordKind.ChannelSend,
            Enumerable.Range(0, received.Count).Select(index => received[index].Kind)
        );
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency;
        while (!condition())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("The managed MeshNode condition was not reached.");
            await Task.Delay(10);
        }
    }

    private sealed class ForgetRecordingAutoConnectExecutor : IZLinkAutoConnectExecutor
    {
        internal List<ZLinkAutoConnectTarget> Connected { get; } = [];
        internal List<ZLinkAutoConnectTarget> Forgotten { get; } = [];

        public bool Connect(ZLinkAutoConnectTarget target)
        {
            Connected.Add(target);
            return false;
        }

        public bool Disconnect(ZLinkAutoConnectTarget target) => true;

        public void ForgetTarget(ZLinkAutoConnectTarget target) => Forgotten.Add(target);
    }

    private sealed class PausedReceivePoller(RoutingId targetRoutingId) : IPoller
    {
        private readonly IPoller _inner = Systems.Zlink.Zlink.CreatePoller();
        private readonly ManualResetEventSlim _resumeReceive = new(false);
        private int _pauseNextReceive;
        private int _disposed;
        private nuint _socketSlot;
        internal readonly TaskCompletionSource ReceivePaused = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal void PauseNextReceive() => Volatile.Write(ref _pauseNextReceive, 1);

        internal void ResumeReceive() => _resumeReceive.Set();

        public int Wait(Span<PollEvent> destination, TimeSpan timeout)
        {
            var count = _inner.Wait(destination, timeout);
            for (var i = 0; i < count; i++)
                if (
                    destination[i].SourceKind == PollSourceKind.Socket
                    && destination[i].Slot == _socketSlot
                    && (destination[i].Revents & PollEventFlags.PollIn) != 0
                    && Interlocked.CompareExchange(ref _pauseNextReceive, 0, 1) == 1
                )
                {
                    ReceivePaused.TrySetResult();
                    _resumeReceive.Wait();
                    break;
                }
            return count;
        }

        public int Size => _inner.Size;

        public void Add(IZlinkSocket socket, PollEventFlags events, nuint slot)
        {
            if (socket is IRouterSocket router && router.GetRoutingId().Equals(targetRoutingId))
                _socketSlot = slot;
            _inner.Add(socket, events, slot);
        }

        public void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot) =>
            _inner.Add(monitor, events, slot);

        public void Add(IZlinkTimer timer, nuint slot) => _inner.Add(timer, slot);

        public void AddFd(int fd, PollEventFlags events, nuint slot) =>
            _inner.AddFd(fd, events, slot);

        public void Modify(IZlinkSocket socket, PollEventFlags events) =>
            _inner.Modify(socket, events);

        public void Modify(ISocketMonitor monitor, PollEventFlags events) =>
            _inner.Modify(monitor, events);

        public void ModifyFd(int fd, PollEventFlags events) => _inner.ModifyFd(fd, events);

        public bool Remove(IZlinkSocket socket) => _inner.Remove(socket);

        public bool Remove(ISocketMonitor monitor) => _inner.Remove(monitor);

        public bool Remove(IZlinkTimer timer) => _inner.Remove(timer);

        public bool Remove(int fd) => _inner.Remove(fd);

        public void Clear() => _inner.Clear();

        public void Close() => Dispose();

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            _resumeReceive.Set();
            _inner.Dispose();
            _resumeReceive.Dispose();
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
