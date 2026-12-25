using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class MessageFlowFailureTests
{
    [Theory]
    [InlineData(null, "decode_error", "value")]
    [InlineData("valid", "handler_exception", "node handler failure")]
    public async Task Node_send_reports_the_failure_once(
        string? value,
        string reason,
        string errorMessage
    )
    {
        const string meshName = "node-send-failure";
        var targetRid = RoutingId.From(Guid.NewGuid().ToString("N"));
        using var flow = new FlowObservation("message_kind", "send", nameof(NodeSendPacket));
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await using (
            var nodes = await NodePair.StartAsync(
                meshName,
                targetRid,
                mesh => mesh.AddRouteSendHandler<NodeSendFailureHandler, NodeSendPacket>(),
                cancellation.Token
            )
        )
        {
            var client = nodes.Client;
            await AssertRefusedAsync(refused =>
                client.SendToNode(meshName, targetRid, refused).Async().AsTask()
            );
            await AssertRefusedAsync(refused =>
                client.RequestToNode(meshName, targetRid, refused).Async<Snapshot>().AsTask()
            );
            await client.SendToNode(meshName, targetRid, new NullableNodeSendPacket(value)).Async();
            await flow.Failure.Task.WaitAsync(cancellation.Token);
        }

        MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.Single(
            flow.Events,
            activity => activity.OperationName == "zlink.dispatch_error"
        );
        AssertFailure(failure, reason, "drop");
        Assert.Contains(errorMessage, Tag(failure, "error_message"));
        Assert.Equal(
            value is null ? 0 : 1,
            flow.Events.Count(activity => Tag(activity, "phase") == "dispatched")
        );
    }

    [ZLinkPacket(nameof(NodeSendPacket))]
    public sealed record NullableNodeSendPacket(string? Value);

    public sealed record NodeSendPacket(string Value);

    internal sealed class NodeSendFailureHandler : IZLinkRouteSendHandler<NodeSendPacket>
    {
        public ValueTask HandleAsync(
            NodeSendPacket message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => throw new InvalidOperationException("node handler failure");
    }

    // A source node connected to the target node that the test configures.
    private sealed class NodePair(IHost source, IHost target) : IAsyncDisposable
    {
        public IZLinkRouteClient Client { get; } =
            source.Services.GetRequiredService<IZLinkRouteClient>();

        public static async Task<NodePair> StartAsync(
            string meshName,
            RoutingId targetRid,
            Action<IZLinkMeshNodeBuilder> configureTarget,
            CancellationToken cancellationToken
        )
        {
            var target = Build(
                meshName,
                mesh => configureTarget(mesh.SetRoutingId(targetRid)),
                ZLinkDiagnosticsLevel.Normal
            );
            IHost? source = null;
            try
            {
                await target.StartAsync(cancellationToken);
                var endpoint = Assert.IsType<string>(
                    target
                        .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                        .GetMeshNodeRuntime(meshName)
                        .Node.MeshStatus()
                        .LocalEndpoint
                );
                source = Build(meshName, mesh => mesh.PeerConnections.Connect(targetRid, endpoint));
                await source.StartAsync(cancellationToken);
                var runtime = source.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
                await foreach (var observation in runtime.ObserveAsync(meshName, cancellationToken))
                {
                    if (
                        observation.Status.Peers.Any(peer =>
                            peer.NodeRid == targetRid && peer.State == ZLinkPeerState.Ready
                        )
                    )
                        break;
                }
                return new NodePair(source, target);
            }
            catch (Exception failure)
            {
                await StopAsync(source, target, failure);
                throw;
            }
        }

        private static IHost Build(
            string meshName,
            Action<IZLinkMeshNodeBuilder> configure,
            ZLinkDiagnosticsLevel? level = null
        )
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                if (level is { } diagnostics)
                    options.ConfigureDispatch().Diagnostics.SetLevel(diagnostics);
                configure(options.AddRouteMesh(meshName).Listen("tcp://127.0.0.1:0"));
            });
            return builder.Build();
        }

        public ValueTask DisposeAsync() => StopAsync(source, target);

        // Stops and disposes both hosts whatever fails, and reports the primary failure first.
        private static async ValueTask StopAsync(
            IHost? source,
            IHost target,
            Exception? primaryFailure = null
        )
        {
            var failures = new ZLinkFailureCollector(primaryFailure);
            foreach (var host in new[] { source, target })
            {
                if (host is null)
                    continue;
                await failures.CaptureAsync(() => new ValueTask(host.StopAsync()));
                failures.Capture(host.Dispose);
            }
            failures.ThrowIfAny();
        }
    }
}
