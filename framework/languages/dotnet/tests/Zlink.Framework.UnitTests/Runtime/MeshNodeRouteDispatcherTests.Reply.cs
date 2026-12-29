using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNode_TerminalErrorReply_ReleasesPermitBeforeReply(bool malformedBody)
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var admission = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        admission.MarkQueued();
        ulong permitsAtReply = ulong.MaxValue;

        var (submissions, _, error) = await DispatchNodeReplyAsync(
            native: false,
            submit: () => SubmitResult.Ok,
            admission: admission,
            missingHandler: !malformedBody,
            malformedBody: malformedBody,
            replyObserved: () => permitsAtReply = queue.GetStatus().PermitsInUse
        );

        Assert.Null(error);
        Assert.Equal(1, submissions);
        Assert.Equal(0UL, permitsAtReply);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
    }

    [Fact]
    public async Task MeshNode_NativeTerminalReply_ReleasesCapturedPermitBeforeSubmit()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var admission = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        admission.MarkQueued();
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        ulong permitsAtReplySubmit = ulong.MaxValue;
        node.NativeTerminalReplySubmitOverride = (reply, _) =>
        {
            permitsAtReplySubmit = queue.GetStatus().PermitsInUse;
            reply.Submit();
            return SubmitResult.Ok;
        };
        var pending = new ZLinkManagedMeshNode.PendingNativeTerminalReply(
            RoutingId.From("native-permit-target"),
            new NodeReply(static () => SubmitResult.Ok),
            [Message.From([1])],
            null
        );

        var result = node.SubmitPreparedNativeReply(pending, admission);

        Assert.Equal(SubmitResult.Ok, result);
        Assert.Equal(0UL, permitsAtReplySubmit);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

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

#if DEBUG
    [Fact]
    public async Task MeshNode_Rid_Native_Reply_That_Cannot_Be_Built_Is_A_Handler_Failure()
    {
        var writes = 0;
        ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = name =>
        {
            if (name == "packed-write" && writes++ == 0)
                throw new InvalidOperationException("The reply cannot be built.");
        };
        try
        {
            var (submissions, logs, error) = await DispatchNodeReplyAsync(
                native: true,
                () => SubmitResult.Ok
            );

            Assert.Null(error);
            Assert.Equal(2, writes);
            Assert.Equal(1, submissions);
            var failure = Assert.Single(
                logs,
                line => line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
            );
            Assert.Contains("reason=handler_exception", failure, StringComparison.Ordinal);
            Assert.Contains("action=reply_error", failure, StringComparison.Ordinal);
        }
        finally
        {
            ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = null;
        }
    }
#endif

    [Fact]
    public async Task MeshNode_Native_Reply_That_Is_Too_Long_Leaves_The_Request_Unanswered()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        var submissions = 0;
        var reply = new ZLinkManagedMeshNode.NativeApplicationReply(
            node,
            new NodeReply(() =>
            {
                submissions++;
                return SubmitResult.Ok;
            }),
            41
        );

        Assert.Throws<ArgumentOutOfRangeException>(() => EncodeNativeReply(reply, int.MaxValue));

        using var record = EncodeNativeReply(reply, 1);
        Assert.Equal(SubmitResult.Ok, reply.Submit(record));
        Assert.Equal(SubmitResult.InvalidState, reply.Submit(record));
        Assert.Equal(1, submissions);
    }

    // The length is checked before the body is read, so one byte can stand for any length.
    private static Message EncodeNativeReply(
        ZLinkManagedMeshNode.NativeApplicationReply reply,
        int bodyLength
    ) =>
        ZLinkEnvelopeCodec.WriteMultipart(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Response,
                "mesh",
                string.Empty,
                ZLinkEnvelopeCodec.DefaultContentType,
                MeshCorrelationId,
                null,
                null,
                null,
                null
            ),
            null,
            null,
            null,
            (reply, bodyLength),
            static (state, header, _) =>
                state.reply.Encode(
                    header,
                    MemoryMarshal.CreateReadOnlySpan(ref (new byte[1])[0], state.bodyLength)
                )
        );

    private static async Task<(
        int Submissions,
        IReadOnlyCollection<string> Logs,
        Exception? Error
    )> DispatchNodeReplyAsync(
        bool native,
        Func<SubmitResult> submit,
        IZLinkMessageSerializer? serializer = null,
        ZLinkApplicationJobQueueLease? admission = null,
        bool missingHandler = false,
        bool malformedBody = false,
        Action? replyObserved = null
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
                    missingHandler ? "UnregisteredRequest" : "ExactRequest",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    MeshCorrelationId,
                    null,
                    null,
                    null,
                    null
                )
            ),
            Message.From(malformedBody ? "{" : "{\"value\":\"route\"}"),
        };
        var received = new ZLinkBackendRouteReceived(
            parts,
            sourceNodeRid: RoutingId.From("source-node"),
            spotId: null,
            requestSeq: 41,
            reply: native
                ? null
                : _ =>
                {
                    replyObserved?.Invoke();
                    return Submit();
                },
            nativeApplicationReply: native
                ? new ZLinkManagedMeshNode.NativeApplicationReply(
                    node,
                    new NodeReply(() =>
                    {
                        replyObserved?.Invoke();
                        return Submit();
                    }),
                    41
                )
                : null,
            payloadOwner: admission is null
                ? null
                : new ZLinkApplicationJobQueueRecordOwner(null, admission)
        );

        var error = await Record.ExceptionAsync(async () =>
            await dispatcher.DispatchBatchAsync([received], CancellationToken.None)
        );

        await taskRunner.StopAsync();
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        return (submissions, loggerFactory.Messages, error);
    }

    private sealed class NodeReply(Func<SubmitResult> submit) : ReplyOperation, ReplySubmitOperation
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
