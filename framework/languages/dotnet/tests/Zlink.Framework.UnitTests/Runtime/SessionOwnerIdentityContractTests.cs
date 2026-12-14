using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Session-Actor binding §4: every runtime encodes the stored Session owner identity
/// unchanged in commands 51 and 54, and the receiving Session owner accepts only an
/// exact match with its current values. The same bytes are checked by the Java,
/// Node.js and C++ suites.
/// </summary>
public sealed class SessionOwnerIdentityContractTests
{
    // protoc fixtures use the owner identities in session-owner-identity-v1.json.
    private static readonly (string Replaced, string Close) ExactOwner = (
        "9a03610a240a076163746f722d6110011a0a6163746f722d6e6f64652102000000000000002803300412390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120062a0973657373696f6e2d613007",
        "b20348080912076163746f722d61180122390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120062a0973657373696f6e2d613007"
    );
    private static readonly (string Replaced, string Close) DifferentOwnerId = (
        "9a03620a240a076163746f722d6110011a0a6163746f722d6e6f646521020000000000000028033004123a0a0c73657373696f6e2d6e6f64651105000000000000001a1273657373696f6e2d686f73742d6f7468657220062a0973657373696f6e2d613007",
        "b20349080912076163746f722d611801223a0a0c73657373696f6e2d6e6f64651105000000000000001a1273657373696f6e2d686f73742d6f7468657220062a0973657373696f6e2d613007"
    );
    private static readonly (string Replaced, string Close) LeaseGenerationEqualsNodeGeneration = (
        "9a03610a240a076163746f722d6110011a0a6163746f722d6e6f64652102000000000000002803300412390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120052a0973657373696f6e2d613007",
        "b20348080912076163746f722d61180122390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120052a0973657373696f6e2d613007"
    );

    [Fact]
    public void Commands_carry_the_descriptor_identity_and_the_Session_owner_compares_it_exactly()
    {
        using var fixture = JsonDocument.Parse(
            File.ReadAllText(
                Path.Combine(
                    Zlink.Framework.Tests.Common.FrameworkTestEnvironment.GetRepoRoot(),
                    "framework/runtime/protocol/fixtures/session-owner-identity-v1.json"
                )
            )
        );
        var root = fixture.RootElement;
        var owner = root.GetProperty("sessionOwner");
        var session = root.GetProperty("session");
        var actor = root.GetProperty("actor");
        var local = new ZLinkServiceWireCodec.RequestSourceFence(
            owner.GetProperty("ownerId").GetString()!,
            ulong.Parse(owner.GetProperty("leaseGeneration").GetString()!),
            RoutingId.From(Convert.FromHexString(owner.GetProperty("nodeRidHex").GetString()!)),
            ulong.Parse(owner.GetProperty("nodeGeneration").GetString()!)
        );
        var sessionRid = Convert.FromHexString(session.GetProperty("sessionRidHex").GetString()!);
        var bindingGeneration = ulong.Parse(session.GetProperty("bindingGeneration").GetString()!);
        var actorId = actor.GetProperty("actorId").GetString()!;
        var objectGeneration = ulong.Parse(actor.GetProperty("objectGeneration").GetString()!);

        // The Actor owner encodes the stored identity unchanged.
        var replaced = ZLinkServiceWireCodec.EncodeBoundSessionReplaced(
            new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
                new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                    actorId,
                    objectGeneration,
                    RoutingId.From(
                        Convert.FromHexString(actor.GetProperty("ownerNodeRidHex").GetString()!)
                    ),
                    ulong.Parse(actor.GetProperty("ownerNodeGeneration").GetString()!),
                    ulong.Parse(actor.GetProperty("authorityOwnerGeneration").GetString()!),
                    ulong.Parse(actor.GetProperty("ownerLeaseGeneration").GetString()!)
                ),
                new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                    local.NodeRid,
                    local.NodeGeneration,
                    local.OwnerId,
                    local.LeaseGeneration,
                    RoutingId.From(sessionRid),
                    bindingGeneration
                )
            )
        );
        Assert.Equal(Convert.FromHexString(ExactOwner.Replaced), replaced);
        var close = ZLinkServiceWireCodec.EncodeBoundSessionClose(
            new Pb.BoundSessionClose
            {
                Correlation = ulong.Parse(root.GetProperty("correlation").GetString()!),
                ActorId = actorId,
                ActorObjectGeneration = objectGeneration,
                Session = new()
                {
                    SessionOwnerNodeRid = ByteString.CopyFrom(local.NodeRid.ToBytes()),
                    SessionOwnerNodeGeneration = local.NodeGeneration,
                    SessionOwnerId = local.OwnerId,
                    SessionOwnerLeaseGeneration = local.LeaseGeneration,
                    SessionRid = ByteString.CopyFrom(sessionRid),
                    RetiredBindingGeneration = bindingGeneration,
                },
            }
        );
        Assert.Equal(Convert.FromHexString(ExactOwner.Close), close);

        Assert.True(Identifies(local, ExactOwner.Replaced, replacement: true));
        Assert.True(Identifies(local, ExactOwner.Close, replacement: false));
        Assert.False(Identifies(local, DifferentOwnerId.Replaced, replacement: true));
        Assert.False(Identifies(local, DifferentOwnerId.Close, replacement: false));
        Assert.False(
            Identifies(local, LeaseGenerationEqualsNodeGeneration.Replaced, replacement: true)
        );
        Assert.False(
            Identifies(local, LeaseGenerationEqualsNodeGeneration.Close, replacement: false)
        );
    }

    [Fact]
    public void A_missing_Session_owner_descriptor_travels_as_Unavailable()
    {
        using var fixture = JsonDocument.Parse(
            File.ReadAllText(
                Path.Combine(
                    Zlink.Framework.Tests.Common.FrameworkTestEnvironment.GetRepoRoot(),
                    "framework/runtime/protocol/fixtures/session-owner-identity-v1.json"
                )
            )
        );
        var unavailable = fixture.RootElement.GetProperty("descriptorUnavailable");
        var terminal = int.Parse(unavailable.GetProperty("terminalResult").GetString()!);
        // service-wire-v1.proto FrameworkErrorCode for Protobuf v2 records.
        const int code = 14; // ROUTE_NOT_CONNECTED
        Assert.Equal("Unavailable", unavailable.GetProperty("errorKind").GetString());

        var (result, failureCode) = ZLinkRequestFailureMapper.TargetFailureReply(
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, "no descriptor")
        );
        Assert.Equal(terminal, (int)result);
        Assert.Equal(code, (int)failureCode);
        var received = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(result, code, "bind")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, received.Kind);
    }

    private static bool Identifies(
        ZLinkServiceWireCodec.RequestSourceFence local,
        string golden,
        bool replacement
    )
    {
        var bytes = Convert.FromHexString(golden);
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(bytes, 1, out var wire, out _));
        if (replacement)
        {
            Assert.NotNull(wire.BoundSessionReplaced);
            var retired = ZLinkServiceWireCodec
                .ProjectBoundSessionReplaced(wire.BoundSessionReplaced)
                .RetiredSession;
            return local.IdentifiesSessionOwner(
                retired.SessionOwnerNodeRid,
                retired.SessionOwnerNodeGeneration,
                retired.SessionOwnerId,
                retired.SessionOwnerLeaseGeneration
            );
        }
        Assert.NotNull(wire.BoundSessionClose);
        var session = wire.BoundSessionClose.Session;
        return local.IdentifiesSessionOwner(
            RoutingId.From(session.SessionOwnerNodeRid.Span),
            session.SessionOwnerNodeGeneration,
            session.SessionOwnerId,
            session.SessionOwnerLeaseGeneration
        );
    }
}
