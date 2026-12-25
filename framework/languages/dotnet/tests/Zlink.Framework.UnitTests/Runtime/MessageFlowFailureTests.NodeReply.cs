using System.Diagnostics;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class MessageFlowFailureTests
{
    [Fact]
    public async Task A_node_reply_that_cannot_be_encoded_is_a_handler_failure()
    {
        const string meshName = "node-reply-failure";
        var timeout = TimeSpan.FromSeconds(20);
        var targetRid = RoutingId.From(Guid.NewGuid().ToString("N"));
        using var flow = new FlowObservation(activity =>
            Tag(activity, "packet_name") == nameof(NodeReplyRequest)
        );
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using (
            var nodes = await NodePair.StartAsync(
                meshName,
                targetRid,
                mesh =>
                    mesh.AddRouteRequestHandler<
                        NodeReplyHandler,
                        NodeReplyRequest,
                        RefusedOutbound
                    >(),
                cancellation.Token
            )
        )
        {
            Task<RefusedOutbound> RequestAsync(string name, bool refuse) =>
                nodes
                    .Client.RequestToNode(meshName, targetRid, new NodeReplyRequest(name, refuse))
                    .Timeout(timeout)
                    .Async<RefusedOutbound>()
                    .AsTask();

            Assert.Equal("before", (await RequestAsync("before", refuse: false)).Name);

            var elapsed = Stopwatch.StartNew();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                RequestAsync("refused", refuse: true)
            );
            Assert.True(elapsed.Elapsed < timeout / 2, $"The error took {elapsed.Elapsed}.");
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, error.Kind);

            Assert.Equal("after", (await RequestAsync("after", refuse: false)).Name);
        }

        MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.Single(
            flow.Events,
            activity => activity.OperationName == "zlink.dispatch_error"
        );
        AssertFailure(failure, "handler_exception", "reply_error");
        Assert.Contains(nameof(RefusedOutbound), Tag(failure, "error_message"));
        Assert.Equal(2, flow.Events.Count(activity => Tag(activity, "phase") == "replied"));
    }

    public sealed record NodeReplyRequest(string Name, bool Refuse);

    internal sealed class NodeReplyHandler
        : IZLinkRouteRequestHandler<NodeReplyRequest, RefusedOutbound>
    {
        public ValueTask<RefusedOutbound> HandleAsync(
            NodeReplyRequest request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) =>
            ValueTask.FromResult(
                new RefusedOutbound(
                    request.Name,
                    request.Refuse ? ProtobufInJsonTests.Message() : null
                )
            );
    }
}
