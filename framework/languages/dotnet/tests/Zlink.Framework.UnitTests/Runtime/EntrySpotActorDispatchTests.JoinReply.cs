using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ActorJoinDispatcher_Encodes_The_Reply_Before_It_Commits_The_Join(
        bool accept,
        bool refuse
    )
    {
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            messageFlowObserver: observer,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            var actors = new ZLinkSpotActorMembership();
            actors.Add(RegisterProbeActor(runtime, actorRef));
            var spot = new JoinReplySpot(accept, refuse);
            var actorJoins = new ZLinkSpotActorJoinRegistry();
            actorJoins.Bind(spot);
            await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(
                runtime.Services
            );
            var invoker = new ZLinkSpotHandlerInvoker(
                handlerInstances,
                spot,
                runtime.Registration.Codecs,
                ZLinkStreamProtocolDefaults.CreateLz4CompressionCodec()
            );
            var nativeSpot = new CapturingSpot();
            var commits = 0;
            var dispatcher = new ZLinkSpotActorJoinDispatcher(
                runtime,
                nativeSpot,
                "join-channel",
                actorJoins,
                actors,
                () => invoker,
                commitAcceptedActorJoin: (_, _) =>
                {
                    commits++;
                    return ValueTask.CompletedTask;
                }
            );
            using var part = ZLinkEnvelopeCodec.EncodePart(
                new ZLinkActorJoinSinglePartEnvelope(ZLinkEnvelopeCodec.DefaultContentType, [])
            );

            var error = await Record.ExceptionAsync(async () =>
                await dispatcher.DispatchAsync(
                    new ZLinkBackendActorJoinRequest(
                        actorRef,
                        actorRef,
                        RoutingId.From("source-node"),
                        "target-spot",
                        1,
                        part,
                        [part]
                    ),
                    CancellationToken.None
                )
            );

            Assert.Equal(accept && !refuse ? 1 : 0, commits);
            Assert.Equal(accept && !refuse ? 0 : 1, nativeSpot.ActorJoinResultCode);
            Assert.Null(error);
            var failures = observer.Events.Where(flow => flow.Outcome == "failed").ToArray();
            if (refuse)
                Assert.Equal("handler_exception", Assert.Single(failures).Reason);
            else
                Assert.Empty(failures);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    // The JSON codec refuses a Protobuf message that is inside another value.
    private static CreationReplyEncodingTests.CreationReply UnencodableReply() =>
        new("refused", ProtobufInJsonTests.Message());

    private sealed class JoinReplySpot(bool accept, bool refuse) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context => throw new NotSupportedException();

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var reply = refuse
                ? ZLinkMessage.From(UnencodableReply())
                : ZLinkMessage.From("join-reply");
            return ValueTask.FromResult(
                accept
                    ? ZLinkSpotActorJoinResult.Accept(reply)
                    : ZLinkSpotActorJoinResult.Reject(reply)
            );
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
