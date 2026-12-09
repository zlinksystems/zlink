using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Identifiers;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    /// <summary>
    /// A push from an Actor to a session bound on another node is one
    /// boundSessionSend(36) record to the Session owner: the Actor fence and
    /// expected binding generation from the Actor's binding, flag 0x10 and the
    /// channel only for `.Unreliable(n)` (04-session/02-session-actor-binding §6).
    /// </summary>
    private static (ZlinkStreamMessageKind Kind, string Body) DescribePushFrame(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var body));
        return (
            ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Kind,
            System.Text.Encoding.UTF8.GetString(body.ToArray())
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData((byte)0)]
    [InlineData((byte)200)]
    public async Task Remote_session_push_is_one_bound_session_send_record(byte? channel)
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var sessionOwner = RoutingId.From("remote-session-node");
            runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                sessionOwner,
                RoutingId.From("session-rid"),
                ZLinkActorBoundSessionBindingToken.Native(RoutingId.From("session-rid")),
                bindingGeneration: 5,
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 3,
                meshName: "entry",
                targetNodeGeneration: 2,
                ownerLeaseGeneration: 4,
                sessionOwnerNodeGeneration: 1
            );

            var call = new ZLinkBoundSessionService(runtime)
                .Create(actor.ActorId)
                .Send(new ProbeRouteMessage("remote-push"));
            if (channel is { } unreliableChannel)
                call = call.Unreliable(unreliableChannel);
            await call.Async();

            var push = Assert.Single(node.BoundSessionPushes);
            Assert.Equal(sessionOwner, push.SessionNodeRid);
            Assert.Equal(
                ServiceWireCodec.EncodeBoundSessionSend36Header(
                    BoundSessionSendFixture.Record(
                        actor.ActorId,
                        actor.Generation,
                        node.RoutingId,
                        2,
                        3,
                        4,
                        5,
                        channel
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                ),
                ServiceWireCodec.EncodeBoundSessionSend36Header(
                    push.Record,
                    ServiceWireCodec.DecodeContext.Empty
                )
            );
            Assert.Equal(channel is null, push.Record.Channel is null);
            // The Actor owner sends the plain Send frame; the Session owner converts it.
            var (kind, body) = DescribePushFrame(push.Frame);
            Assert.Equal(ZlinkStreamMessageKind.Send, kind);
            Assert.Contains("remote-push", body);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
