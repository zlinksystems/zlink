using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNode_Rid_Reply_That_Cannot_Be_Encoded_Is_A_Handler_Failure(bool native)
    {
        var serializer = new RefusingReplySerializer();

        var (submissions, logs, error) = await DispatchNodeReplyAsync(
            native,
            () => SubmitResult.Ok,
            serializer
        );

        Assert.Null(error);
        Assert.Equal(1, submissions);
        // The error reply does not use the application codec.
        Assert.Equal(1, serializer.Calls);
        var failure = Assert.Single(
            logs,
            line => line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
        );
        Assert.Contains("reason=handler_exception", failure, StringComparison.Ordinal);
        Assert.Contains("action=reply_error", failure, StringComparison.Ordinal);
        Assert.DoesNotContain(
            logs,
            line => line.Contains("phase=replied", StringComparison.Ordinal)
        );
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task MeshNode_Rid_Reply_That_Cannot_Be_Submitted_Is_Not_A_Handler_Failure(
        bool native,
        bool throws
    )
    {
        var (submissions, logs, error) = await DispatchNodeReplyAsync(
            native,
            () => throws ? throw new IOException("reply submission") : SubmitResult.NotConnected
        );

        if (throws)
            Assert.IsType<IOException>(error);
        else
            Assert.Equal(
                ZlinkSubmitException.ErrorCode.NotConnected,
                Assert.IsType<ZlinkSubmitException>(error).Result
            );
        Assert.Equal(1, submissions);
        Assert.DoesNotContain(
            logs,
            line =>
                line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                || line.Contains("phase=replied", StringComparison.Ordinal)
        );
    }

    private static async Task<(
        int Submissions,
        IReadOnlyCollection<string> Logs,
        Exception? Error
    )> DispatchNodeReplyAsync(
        bool native,
        Func<SubmitResult> submit,
        IZLinkMessageSerializer? serializer = null
    )
    {
        var loggerFactory = new MeshFlowLoggerFactory();
        await using var services = new ServiceCollection()
            .AddSingleton<ILoggerFactory>(loggerFactory)
            .AddSingleton(new MeshRouteContextCapture())
            .AddTransient<MeshRouteRequestHandler>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        if (serializer is not null)
            registration.Codecs.AddSerializer("application/x-mesh-test", serializer);
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        spotNode.RouteRequestHandlers.Add(
            new ZLinkRouteHandlerRegistration(
                typeof(MeshRouteRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "ExactRequest"
            )
        );
        var taskRunner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(
                services,
                registration,
                spotNode,
                new ZLinkFrameworkRuntime(
                    services,
                    null!,
                    registration,
                    new ZLinkHandlerRegistry([]),
                    new ZLinkHandlerDispatcher(
                        services.GetRequiredService<IServiceScopeFactory>(),
                        registration
                    )
                ),
                taskRunner
            )
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        var submissions = 0;
        SubmitResult Submit()
        {
            submissions++;
            return submit();
        }
        var parts = new[]
        {
            ZLinkEnvelopeCodec.EncodeHeader(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "mesh",
                    "ExactRequest",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    MeshCorrelationId,
                    null,
                    null,
                    null,
                    null
                )
            ),
            Message.From("{\"value\":\"route\"}"),
        };
        var received = new ZLinkBackendRouteReceived(
            parts,
            sourceNodeRid: RoutingId.From("source-node"),
            spotId: null,
            requestSeq: 41,
            reply: native ? null : _ => Submit(),
            nativeApplicationReply: native
                ? new ZLinkManagedMeshNode.NativeApplicationReply(node, new NodeReply(Submit), 41)
                : null
        );

        var error = await Record.ExceptionAsync(async () =>
            await dispatcher.DispatchBatchAsync([received], CancellationToken.None)
        );

        await taskRunner.StopAsync();
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        return (submissions, loggerFactory.Messages, error);
    }

    private sealed class NodeReply(Func<SubmitResult> submit)
        : ReplyOperation,
            ReplySubmitOperation
    {
        public ReplySubmitOperation Message(Message message) => this;

        public void Submit()
        {
            var result = submit();
            if (result != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
        }
    }

    private sealed class RefusingReplySerializer : IZLinkMessageSerializer
    {
        public int Calls { get; private set; }

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            Calls++;
            throw new InvalidOperationException("The reply cannot be encoded.");
        }

        public object Deserialize(ZLinkEncodedPayload payload, Type type) =>
            throw new NotSupportedException();
    }
}
