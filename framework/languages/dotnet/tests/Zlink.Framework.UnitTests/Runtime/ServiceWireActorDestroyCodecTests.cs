using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceWireActorDestroyCodecTests
{
    [Fact]
    public void Generated_actorDestroy27_vector_is_byte_identical_and_round_trips()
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
        var generated = ActorDestroyRecord().ToByteArray();

        var encoded = ZLinkServiceWireCodec.EncodeActorDestroy(operation);

        Assert.Equal(generated, encoded);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeActorDestroy(
                generated,
                "mesh",
                out var decoded,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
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
    public void ServiceRecord_preserves_actor_destroy_validation(string vector, string expectedError)
    {
        var record = ActorDestroyRecord();
        var bytes = record.ToByteArray();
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
                bytes = new Pb.ServiceRecord { LivenessProbe = new() { ProbeId = 1 } }.ToByteArray();
                break;
            case "missing-fence":
                record.ActorDestroy.Actor = null;
                bytes = record.ToByteArray();
                break;
            case "truncated-body":
                bytes = bytes[..^1];
                break;
            case "trailing-body":
                bytes = [.. bytes, 0];
                break;
        }

        var accepted = ZLinkServiceWireCodec.TryDecodeActorDestroy(bytes, "mesh", out var decoded, out var error);
        Assert.Equal(expectedError, error.ToString());
        Assert.Equal(vector == "valid", accepted);
        if (!accepted)
            return;
        Assert.Equal(42UL, decoded.Operation.Correlation);
        Assert.Equal("actor-27", decoded.Operation.Actor.ActorId);
        Assert.Equal(17UL, decoded.Operation.Actor.ObjectGeneration);
        Assert.Equal(RoutingId.From(new byte[] { 1, 2, 3 }), decoded.Operation.TargetNodeRid);
        Assert.Equal(19UL, decoded.Operation.TargetNodeGeneration);
        Assert.Equal(23UL, decoded.Operation.AuthorityOwnerGeneration);
        Assert.Equal(29UL, decoded.Operation.OwnerLeaseGeneration);
    }

    private static Pb.ServiceRecord ActorDestroyRecord() => new()
    {
        ActorDestroy = new()
        {
            Correlation = 42,
            Actor = new()
            {
                ActorId = "actor-27", ActorObjectGeneration = 17,
                TargetNodeRid = ByteString.CopyFrom(new byte[] { 1, 2, 3 }),
                TargetNodeGeneration = 19, ExpectedAuthorityOwnerGeneration = 23,
                ExpectedOwnerLeaseGeneration = 29,
            },
        },
    };
}
