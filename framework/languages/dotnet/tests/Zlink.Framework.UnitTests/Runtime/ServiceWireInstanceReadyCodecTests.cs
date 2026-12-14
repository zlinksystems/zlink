using Google.Protobuf;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ServiceWireInstanceReadyCodecTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Ready_route_preserves_only_the_call_intent(bool instanceIntent)
    {
        var source = RoutingId.From(new byte[] { 1, 2, 3 });
        var snapshot = new ZLinkSpotHandleSnapshot(
            "mesh",
            RoutingId.From(new byte[] { 4, 5, 6 }),
            "ready-spot",
            7,
            ZLinkSpotKind.Instance,
            8,
            9,
            10,
            "owner",
            "version"
        );
        var route = Assert.IsType<Pb.InstanceRouteV1.Types.Case1>(
            ZLinkServiceWireCodec.CreateInstanceReadyRoute(snapshot, instanceIntent)
        );
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotReady(
            route,
            11,
            source,
            string.Empty,
            new MeshOperationId(12, 13),
            request: true,
            metadata: default,
            payloadBytes: 8
        );

        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                head,
                2,
                out var wire,
                out _,
                payloadBytes: 8
            )
        );
        Assert.True(
            ZLinkServiceWireCodec.TryProjectInstanceSpotReady(
                wire.InstanceSpot,
                out var decoded,
                out var decodedSource
            )
        );
        Assert.Equal(instanceIntent, decoded.InstanceIntent);
        Assert.Equal(source, decodedSource);
        Assert.Equal(snapshot.Generation, decoded.TargetSpotGeneration);
        Assert.Equal(snapshot.AuthorityOwnerGeneration, decoded.AuthorityOwnerGeneration);
        Assert.Equal(snapshot.OwnerLeaseGeneration, decoded.OwnerLeaseGeneration);

        Assert.Equal(instanceIntent, wire.InstanceSpot.Route.Case1.InstanceIntent);
        wire.InstanceSpot.Route.Case1.ClearInstanceIntent();
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                wire.ToByteArray(),
                2,
                out _,
                out _,
                payloadBytes: 8
            )
        );
    }

    [Fact]
    public void Ready_send_has_the_schema_required_zero_operation()
    {
        var source = RoutingId.From(new byte[] { 1, 2, 3 });
        var snapshot = new ZLinkSpotHandleSnapshot(
            "mesh",
            source,
            "ready-send",
            7,
            ZLinkSpotKind.Instance,
            8,
            9,
            10,
            "owner",
            "version"
        );
        var route = Assert.IsType<Pb.InstanceRouteV1.Types.Case1>(
            ZLinkServiceWireCodec.CreateInstanceReadyRoute(snapshot, true)
        );
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotReady(
            route,
            11,
            source,
            string.Empty,
            default,
            request: false,
            metadata: default,
            payloadBytes: 8
        );

        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                head,
                2,
                out var wire,
                out _,
                payloadBytes: 8
            )
        );
        Assert.True(
            ZLinkServiceWireCodec.TryProjectInstanceSpotReady(
                wire.InstanceSpot,
                out var decoded,
                out _
            )
        );
        Assert.True(decoded.InstanceIntent);
        Assert.Equal(default, decoded.OperationId);
        Assert.Equal((ulong)0, decoded.Correlation);
        Assert.Null(wire.InstanceSpot.Metadata);
        Assert.Null(wire.InstanceSpot.Operation);
        Assert.Null(wire.InstanceSpot.ReplyRoute);
    }
}
