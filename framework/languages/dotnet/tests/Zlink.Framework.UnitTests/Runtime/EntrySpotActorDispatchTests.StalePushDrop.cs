namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    /// <summary>
    /// stream_session_id is the session the push went to (03-message-flow-tracing.en.md:198).
    /// A record 36 whose expected binding generation matches nothing (a late push after the
    /// Actor was bound again) went to no session, so its drop record carries none; the
    /// current session of that Actor must not be written in its place.
    /// </summary>
    [Fact]
    public async Task Late_push_drop_does_not_record_the_current_session()
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var stream = new FailedSessionStream(new InvalidOperationException("unused"));
            var context = new ZLinkSessionContext(
                runtime,
                stream,
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var bound = new ZLinkSessionActor(
                context,
                actor.ActorId,
                stream.RoutingId!.Value,
                "late-push-binding"
            );
            runtime.BindSessionActor(
                actor.ActorId,
                context,
                bound.BindingToken,
                bound,
                7,
                ZLinkSessionBindingRoute.Create(
                    new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                    "entry",
                    1,
                    1,
                    1
                ),
                11,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            // The push was sent for binding generation 6; the Actor is bound at 7 now.
            var late = BoundSessionSendFixture.Record(
                actor.ActorId,
                actor.Generation,
                actor.NodeRid,
                1,
                1,
                1,
                6
            );

            await runtime.AdmitBoundSessionSendAsync(node.RoutingId, late, [1]);

            var drop = Assert.Single(
                flow.Events,
                item => item.Action == "drop" && item.ActorId == actor.ActorId
            );
            Assert.Equal("stale_target", drop.Reason);
            Assert.Null(drop.StreamSessionId);
            Assert.Equal(0, stream.Attempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
