using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceWireActorDestroyCodecTests
{
    // protoc --encode=zlink.framework.service.v1.ServiceRecord, pinned schema.
    private const string ActorDestroyGolden =
        "da0122082a121e0a086163746f722d323710111a030102032113000000000000002817301d";

    [Fact]
    public void ActorDestroy27_matches_independent_protobuf_bytes_and_round_trips()
    {
        var targetNodeRid = RoutingId.From(new byte[] { 1, 2, 3 });
        var operation = new ActorDestroyOperation(
            42,
            new ActorRef("actor-27", 17, "mesh", targetNodeRid),
            targetNodeRid,
            19,
            23,
            29
        );
        var generated = Convert.FromHexString(ActorDestroyGolden);

        var encoded = ZLinkServiceWireCodec.EncodeActorDestroy(operation);

        Assert.Equal(generated, encoded);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(generated, 1, out var wire, out var error)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        var decoded = ZLinkServiceWireCodec.ProjectActorDestroy(
            Assert.IsType<Pb.ActorDestroy>(wire.ActorDestroy),
            "mesh"
        );
        Assert.Equal(operation, decoded.Operation);
        Assert.Equal(29UL, decoded.Operation.OwnerLeaseGeneration);
    }

    [Theory]
    [InlineData("valid", "None")]
    [InlineData("truncated-tag", "TruncatedField")]
    [InlineData("bad-tag", "TruncatedField")]
    [InlineData("old-prefix", "TruncatedField")]
    [InlineData("command", "UnknownCommand")]
    [InlineData("missing-fence", "InvalidField")]
    [InlineData("truncated-body", "TruncatedField")]
    [InlineData("trailing-body", "TruncatedField")]
    public void ServiceRecord_preserves_actor_destroy_validation(
        string vector,
        string expectedError
    )
    {
        var bytes = Convert.FromHexString(ActorDestroyGolden);
        switch (vector)
        {
            case "truncated-tag":
                bytes = bytes[..1];
                break;
            case "bad-tag":
                bytes[0] = 0;
                break;
            case "old-prefix":
                bytes = [90, 77, 1, 27, 0, .. bytes];
                break;
            case "command":
                bytes = new Pb.ServiceRecord
                {
                    LivenessProbe = new() { ProbeId = 1 },
                }.ToByteArray();
                break;
            case "missing-fence":
                // Command 27 whose body carries only correlation 42.
                bytes = Convert.FromHexString("da0102082a");
                break;
            case "truncated-body":
                bytes = bytes[..^1];
                break;
            case "trailing-body":
                bytes = [.. bytes, 0];
                break;
        }

        var parsed = ZLinkServiceWireCodec.TryDecodeServiceRecord(
            bytes,
            1,
            out var wire,
            out var error
        );
        Assert.Equal(vector is "valid" or "command", parsed);
        if (!parsed)
        {
            Assert.Equal(expectedError, error.ToString());
            return;
        }

        if (vector == "command")
        {
            Assert.Equal(Pb.ServiceRecord.CommandOneofCase.LivenessProbe, wire.CommandCase);
            Assert.Null(wire.ActorDestroy);
            return;
        }

        Assert.Equal(expectedError, error.ToString());
        var decoded = ZLinkServiceWireCodec.ProjectActorDestroy(
            Assert.IsType<Pb.ActorDestroy>(wire.ActorDestroy),
            "mesh"
        );
        Assert.Equal(42UL, decoded.Operation.Correlation);
        Assert.Equal("actor-27", decoded.Operation.Actor.ActorId);
        Assert.Equal(17UL, decoded.Operation.Actor.ObjectGeneration);
        Assert.Equal(RoutingId.From(new byte[] { 1, 2, 3 }), decoded.Operation.TargetNodeRid);
        Assert.Equal(19UL, decoded.Operation.TargetNodeGeneration);
        Assert.Equal(23UL, decoded.Operation.AuthorityOwnerGeneration);
        Assert.Equal(29UL, decoded.Operation.OwnerLeaseGeneration);
    }
}
